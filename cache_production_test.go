package axios4go

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// This file is the acceptance suite for the production-grade multi-tenant
// cache contract (acceptance checks A1-A8):
//
//	A1  expired-key concurrent refresh coalesces to <= 1 origin call
//	A2  credentials / bodies / tenant headers are isolated per key
//	A3  cache hits still run ValidateStatus and response interceptors
//	A4  Close stops background activity, is idempotent and rejects writes
//	A5  P95 burst <= 300ms and pure-hit P99 <= 5ms
//	A6  MaxSize evicts the oldest entry and the size never exceeds the cap
//	A7  ForceRefresh goes to origin and writes the fresh result back
//	A8  shared RequestOptions used concurrently is race-free
//
// The tests exercise the real Client + MemoryCache + httptest adapter stack;
// no cache double is used for the lifecycle/eviction/coalescing claims.

// prodBurstServer is an httptest server that counts origin calls and can hold
// every leader handler on a gate so a concurrent burst is guaranteed to overlap
// inside the single-flight window.
type prodBurstServer struct {
	server *httptest.Server

	calls atomic.Int32

	// gate, when non-nil, blocks each handler after counting while armGate is
	// set. Arming after a warm request lets the warm call pass through.
	gate    chan struct{}
	armGate atomic.Bool

	// identity optionally echoes a request-derived identity in the body so
	// tests can assert every participant received the leader's payload.
	identity func(r *http.Request) string
}

func newProdBurstServer(t *testing.T, gate chan struct{}, identity func(*http.Request) string) *prodBurstServer {
	t.Helper()
	s := &prodBurstServer{gate: gate, identity: identity}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := s.calls.Add(1)
		if s.gate != nil && s.armGate.Load() {
			<-s.gate
		}
		w.Header().Set("Content-Type", "application/json")
		id := "default"
		if s.identity != nil {
			id = s.identity(r)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"call":     n,
			"identity": id,
			"path":     r.URL.Path,
		})
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *prodBurstServer) URL() string { return s.server.URL }

// prodNewClient builds a Client backed by a fresh MemoryCache and registers
// cache.Close with t.Cleanup.
func prodNewClient(t *testing.T, serverURL string, maxSize int) (*Client, *MemoryCache) {
	t.Helper()
	cache := NewMemoryCache(&MemoryCacheOptions{MaxSize: maxSize})
	t.Cleanup(cache.Close)
	client := NewClientWithCache(serverURL, &CacheConfig{
		Cache:      cache,
		DefaultTTL: time.Minute,
	})
	return client, cache
}

// prodStartBurst releases n goroutines at a start barrier and returns their
// per-index latencies/results plus a done channel closed once every goroutine
// has finished. Slices are written by distinct indices and must only be read
// after <-done.
func prodStartBurst(n int, fn func(i int) (*Response, error)) ([]time.Duration, []*Response, []error, <-chan struct{}) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	latencies := make([]time.Duration, n)
	responses := make([]*Response, n)
	errs := make([]error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			<-start
			begin := time.Now()
			responses[i], errs[i] = fn(i)
			latencies[i] = time.Since(begin)
		}(i)
	}
	close(start)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	return latencies, responses, errs, done
}

// prodRunBurst is the synchronous variant of prodStartBurst.
func prodRunBurst(n int, fn func(i int) (*Response, error)) ([]time.Duration, []*Response, []error) {
	latencies, responses, errs, done := prodStartBurst(n, fn)
	<-done
	return latencies, responses, errs
}

func prodPercentile(durations []time.Duration, p float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	// Nearest-rank percentile: the element at 1-based rank ceil(p*n).
	idx := int(p*float64(len(sorted))+0.999999) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func prodMax(durations []time.Duration) time.Duration {
	var max time.Duration
	for _, d := range durations {
		if d > max {
			max = d
		}
	}
	return max
}

// waitForCalls polls until the server reports at least want origin calls.
func prodWaitForCalls(calls *atomic.Int32, want int32, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if calls.Load() >= want {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return calls.Load() >= want
}

// TestProductionCache_NormalHit covers the basic miss-then-hit happy path and
// the stats accounting.
func TestProductionCache_NormalHit(t *testing.T) {
	srv := newProdBurstServer(t, nil, nil)
	client, cache := prodNewClient(t, srv.URL(), 0)

	opts := func() *RequestOptions {
		return &RequestOptions{URL: "/data", Cache: CacheEnabled(time.Minute)}
	}

	first, err := client.Request(opts())
	if err != nil {
		t.Fatalf("first request: %v", err)
	}
	second, err := client.Request(opts())
	if err != nil {
		t.Fatalf("second request: %v", err)
	}
	if srv.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 origin call for miss+hit, got %d", srv.calls.Load())
	}
	if string(first.Body) != string(second.Body) {
		t.Fatalf("hit returned different body:\nfirst=%s\nsecond=%s", first.Body, second.Body)
	}
	stats := cache.Stats()
	if stats.Hits != 1 || stats.Misses != 1 {
		t.Fatalf("unexpected stats: %+v", stats)
	}
}

// TestProductionCache_HitRunsValidationAndInterceptors is A3: every cache hit
// must pass through ValidateStatus and the response interceptors, and a failed
// validation must surface as an error.
func TestProductionCache_HitRunsValidationAndInterceptors(t *testing.T) {
	srv := newProdBurstServer(t, nil, nil)
	client, _ := prodNewClient(t, srv.URL(), 0)

	var interceptorCalls atomic.Int32
	interceptor := func(*http.Response) error {
		interceptorCalls.Add(1)
		return nil
	}
	opts := func(validate func(int) bool) *RequestOptions {
		return &RequestOptions{
			URL:            "/data",
			Cache:          CacheEnabled(time.Minute),
			ValidateStatus: validate,
			InterceptorOptions: InterceptorOptions{
				ResponseInterceptors: ResponseInterceptors{interceptor},
			},
		}
	}

	if _, err := client.Request(opts(nil)); err != nil {
		t.Fatalf("warm request: %v", err)
	}
	if _, err := client.Request(opts(nil)); err != nil {
		t.Fatalf("cached hit with passing validator: %v", err)
	}
	if got := interceptorCalls.Load(); got != 2 {
		t.Fatalf("response interceptor should run once on origin and once on hit, got %d calls", got)
	}

	if _, err := client.Request(opts(func(status int) bool { return status == http.StatusOK && false })); err == nil {
		t.Fatal("ValidateStatus failure on cache hit was not returned as an error")
	}

	// An interceptor error on a hit must also propagate.
	badInterceptor := func(*http.Response) error { return errors.New("interceptor boom") }
	badOpts := &RequestOptions{
		URL:   "/data",
		Cache: CacheEnabled(time.Minute),
		InterceptorOptions: InterceptorOptions{
			ResponseInterceptors: ResponseInterceptors{badInterceptor},
		},
	}
	if _, err := client.Request(badOpts); err == nil || !strings.Contains(err.Error(), "interceptor boom") {
		t.Fatalf("expected interceptor error on cache hit, got %v", err)
	}
}

// TestProductionCache_ConcurrentExpiredRefreshSingleFlight is A1 + A5:
// 200 goroutines hit one expired key simultaneously; the origin is called at
// most once, everyone receives the same payload, and the P95 latency is within
// the 300ms budget.
func TestProductionCache_ConcurrentExpiredRefreshSingleFlight(t *testing.T) {
	gate := make(chan struct{})
	closeGate := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(closeGate)
	srv := newProdBurstServer(t, gate, func(r *http.Request) string { return "shared" })
	client, _ := prodNewClient(t, srv.URL(), 0)

	// Populate with a short TTL and let it expire.
	warm := &RequestOptions{URL: "/expensive", Cache: CacheEnabled(60 * time.Millisecond)}
	if _, err := client.Request(warm); err != nil {
		t.Fatalf("warm request: %v", err)
	}
	if srv.calls.Load() != 1 {
		t.Fatalf("warm origin calls = %d, want 1", srv.calls.Load())
	}
	time.Sleep(150 * time.Millisecond)

	const n = 200
	burstOpts := func() *RequestOptions {
		return &RequestOptions{
			URL:     "/expensive",
			Timeout: 5000, // keep the gate hold well inside the client deadline under load
			Cache:   CacheEnabled(time.Minute),
		}
	}

	// Arm the gate only after the warm request has completed so the warm call
	// is not held back.
	srv.armGate.Store(true)
	latencies, responses, errs, burstDone := prodStartBurst(n, func(int) (*Response, error) {
		return client.Request(burstOpts())
	})

	// The burst leader enters the handler and parks on the gate. Wait for the
	// single leader, give all waiters time to join the flight, then release
	// the origin and wait for the whole burst.
	if !prodWaitForCalls(&srv.calls, 2, 2*time.Second) {
		closeGate()
		<-burstDone
		t.Fatalf("timed out waiting for burst leader; calls=%d", srv.calls.Load())
	}
	time.Sleep(150 * time.Millisecond)
	closeGate()
	<-burstDone

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d failed: %v", i, err)
		}
		if responses[i] == nil {
			t.Fatalf("goroutine %d got nil response", i)
		}
	}
	if got := srv.calls.Load(); got != 2 {
		t.Fatalf("expired concurrent refresh triggered %d origin calls (1 warm + %d burst), want total 2 (burst coalesced to 1)", got, got-1)
	}

	wantBody := `{"call":2,"identity":"shared","path":"/expensive"}` + "\n"
	for i, resp := range responses {
		if string(resp.Body) != wantBody {
			t.Fatalf("goroutine %d got body %q, want leader payload %q", i, resp.Body, wantBody)
		}
	}

	p95 := prodPercentile(latencies, 0.95)
	t.Logf("expired burst n=%d p50=%v p95=%v max=%v originCalls=%d",
		n, prodPercentile(latencies, 0.50), p95, prodMax(latencies), srv.calls.Load())
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 burst completion %v exceeds 300ms budget", p95)
	}
}

// TestProductionCache_ConcurrentForceRefreshSingleFlight is the force-refresh
// half of A1/A7: a 200-strong ForceRefresh burst triggers one origin call and
// all callers receive the refreshed payload; afterwards a normal request hits
// the new entry.
func TestProductionCache_ConcurrentForceRefreshSingleFlight(t *testing.T) {
	gate := make(chan struct{})
	closeGate := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(closeGate)
	srv := newProdBurstServer(t, gate, nil)
	client, _ := prodNewClient(t, srv.URL(), 0)

	normal := &RequestOptions{URL: "/fresh", Cache: CacheEnabled(time.Minute)}
	warm, err := client.Request(normal)
	if err != nil {
		t.Fatalf("warm: %v", err)
	}
	if !strings.Contains(string(warm.Body), `"call":1`) {
		t.Fatalf("unexpected warm body %s", warm.Body)
	}

	const n = 200
	forceOpts := func() *RequestOptions {
		return &RequestOptions{
			URL:     "/fresh",
			Timeout: 5000,
			Cache: &RequestCacheOptions{
				Enabled:      Bool(true),
				TTL:          time.Minute,
				ForceRefresh: true,
			},
		}
	}
	srv.armGate.Store(true)
	_, responses, errs, burstDone := prodStartBurst(n, func(int) (*Response, error) {
		return client.Request(forceOpts())
	})

	if !prodWaitForCalls(&srv.calls, 2, 2*time.Second) {
		closeGate()
		<-burstDone
		t.Fatalf("timed out waiting for force leader; calls=%d", srv.calls.Load())
	}
	time.Sleep(200 * time.Millisecond)
	closeGate()
	<-burstDone

	for i, err := range errs {
		if err != nil {
			t.Fatalf("force goroutine %d: %v", i, err)
		}
		if responses[i] == nil {
			t.Fatalf("force goroutine %d got nil response", i)
		}
		if !strings.Contains(string(responses[i].Body), `"call":2`) {
			t.Fatalf("force goroutine %d got %s, want refreshed call:2 payload", i, responses[i].Body)
		}
	}
	if got := srv.calls.Load(); got != 2 {
		t.Fatalf("concurrent ForceRefresh produced %d origin calls (want 2 total: 1 warm + 1 coalesced burst)", got)
	}

	// A subsequent ordinary request must serve the freshly written entry.
	after, err := client.Request(normal)
	if err != nil {
		t.Fatalf("post-refresh normal request: %v", err)
	}
	if !strings.Contains(string(after.Body), `"call":2`) {
		t.Fatalf("normal request after force refresh got stale body %s", after.Body)
	}
	if got := srv.calls.Load(); got != 2 {
		t.Fatalf("post-refresh hit unexpectedly hit origin, calls=%d", got)
	}
}

// TestProductionCache_SequentialForceRefreshWritesBack is A7 for the single
// request case: ForceRefresh bypasses the existing entry, fetches once and
// overwrites the cache so the next normal request sees the new result.
func TestProductionCache_SequentialForceRefreshWritesBack(t *testing.T) {
	srv := newProdBurstServer(t, nil, nil)
	client, cache := prodNewClient(t, srv.URL(), 0)

	opts := func(force bool) *RequestOptions {
		c := CacheEnabled(time.Minute)
		c.ForceRefresh = force
		return &RequestOptions{URL: "/item", Cache: c}
	}

	first, err := client.Request(opts(false))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(first.Body), `"call":1`) {
		t.Fatalf("first body: %s", first.Body)
	}
	refreshed, err := client.Request(opts(true))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(refreshed.Body), `"call":2`) {
		t.Fatalf("force refresh body should be call:2, got %s", refreshed.Body)
	}
	hit, err := client.Request(opts(false))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(hit.Body), `"call":2`) {
		t.Fatalf("cache was not updated by ForceRefresh: %s", hit.Body)
	}
	if srv.calls.Load() != 2 {
		t.Fatalf("origin calls = %d, want 2", srv.calls.Load())
	}
	if cache.Stats().Size != 1 {
		t.Fatalf("expected exactly 1 cached entry for one key, size=%d", cache.Stats().Size)
	}
}

// TestProductionCache_CloseIdempotentStopsCleanupAndRejectsWrites is A4 at the
// MemoryCache level: repeated Close is panic-free, the cleanup goroutine has
// exited when Close returns, and no new entries can be stored afterwards.
func TestProductionCache_CloseIdempotentStopsCleanupAndRejectsWrites(t *testing.T) {
	cache := NewMemoryCache(&MemoryCacheOptions{CleanupInterval: 5 * time.Millisecond})

	entry := &CacheEntry{
		Body:       []byte("seed"),
		StatusCode: http.StatusOK,
		Headers:    http.Header{},
		CreatedAt:  time.Now(),
	}
	cache.Set("seed", entry, time.Minute)

	closeStart := time.Now()
	cache.Close()
	cache.Close()
	cache.Close()
	if d := time.Since(closeStart); d > 2*time.Second {
		t.Fatalf("Close blocked for %v waiting on cleanup goroutine", d)
	}

	// No cleanupLoop goroutine may remain for this cache.
	stackBuf := make([]byte, 1<<20)
	n := runtime.Stack(stackBuf, true)
	if strings.Contains(string(stackBuf[:n]), "MemoryCache).cleanupLoop") {
		t.Fatalf("cleanup goroutine still present after Close:\n%s", stackBuf[:n])
	}

	before := cache.Stats().Size
	for i := 0; i < 20; i++ {
		cache.Set(fmt.Sprintf("after-close-%d", i), entry, time.Minute)
	}
	if after := cache.Stats().Size; after != before {
		t.Fatalf("cache grew after Close: before=%d after=%d", before, after)
	}
	if got := cache.Get("after-close-0"); got != nil {
		t.Fatal("Set after Close must not create a retrievable entry")
	}
	// Existing entries remain readable after close.
	if got := cache.Get("seed"); got == nil || string(got.Body) != "seed" {
		t.Fatalf("pre-close entry should remain readable, got %+v", got)
	}
}

// TestProductionCache_ClientRequestsAfterClose is the A4 trigger "close then
// keep issuing cached requests": requests still succeed, closed-cache writes
// are dropped and the cache size never grows.
func TestProductionCache_ClientRequestsAfterClose(t *testing.T) {
	srv := newProdBurstServer(t, nil, func(r *http.Request) string { return r.URL.Path })
	cache := NewMemoryCache(nil)
	client := NewClientWithCache(srv.URL(), &CacheConfig{Cache: cache, DefaultTTL: time.Minute})

	if _, err := client.Request(&RequestOptions{URL: "/a", Cache: CacheEnabled(time.Minute)}); err != nil {
		t.Fatal(err)
	}
	if cache.Stats().Size != 1 {
		t.Fatalf("pre-close size = %d, want 1", cache.Stats().Size)
	}
	cache.Close()

	// The existing key is still served from the (read-only) cache.
	again, err := client.Request(&RequestOptions{URL: "/a", Cache: CacheEnabled(time.Minute)})
	if err != nil {
		t.Fatalf("read from closed cache failed: %v", err)
	}
	if !strings.Contains(string(again.Body), `"/a"`) {
		t.Fatalf("expected cached /a payload, got %s", again.Body)
	}
	callsAfterClose := srv.calls.Load()

	// New keys miss, reach the origin successfully, but their Set is rejected.
	for i := 0; i < 5; i++ {
		resp, err := client.Request(&RequestOptions{
			URL:   fmt.Sprintf("/b-%d", i),
			Cache: CacheEnabled(time.Minute),
		})
		if err != nil {
			t.Fatalf("request to /b-%d after close: %v", i, err)
		}
		if resp == nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("unexpected response after close: %+v", resp)
		}
	}
	if got := cache.Stats().Size; got != 1 {
		t.Fatalf("closed cache must not grow, size=%d want 1", got)
	}
	if srv.calls.Load() != callsAfterClose+5 {
		t.Fatalf("new keys should have reached origin once each: before=%d after=%d", callsAfterClose, srv.calls.Load())
	}

	// Repeated close via the cache handle used by cleanups must stay safe.
	cache.Close()
}

// TestProductionCache_TenantCredentialBodyIsolation is A2: different API keys,
// basic credentials, tenant headers, query params and request bodies each map to
// their own cached response and never observe another identity's payload.
func TestProductionCache_TenantCredentialBodyIsolation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		identity := strings.Join([]string{
			r.Header.Get("X-Tenant-ID"),
			r.Header.Get("X-Api-Key"),
			r.Header.Get("Authorization"),
			string(body),
			r.URL.RawQuery,
		}, "|")
		w.Header().Set("Content-Type", "text/plain")
		_, _ = w.Write([]byte(identity))
	}))
	defer srv.Close()

	cache := NewMemoryCache(nil)
	defer cache.Close()
	client := NewClientWithCache(srv.URL, &CacheConfig{
		Cache:            cache,
		DefaultTTL:       time.Minute,
		CacheableMethods: []string{"GET", "POST"},
	})

	cases := []struct {
		name string
		opts *RequestOptions
		want string
	}{
		{
			name: "tenant-header-a",
			opts: &RequestOptions{URL: "/users", Headers: map[string]string{"X-Tenant-ID": "acme"}, Cache: CacheEnabled(time.Minute)},
			want: "acme||||",
		},
		{
			name: "tenant-header-b",
			opts: &RequestOptions{URL: "/users", Headers: map[string]string{"X-Tenant-ID": "globex"}, Cache: CacheEnabled(time.Minute)},
			want: "globex||||",
		},
		{
			name: "api-key-alice",
			opts: &RequestOptions{URL: "/users", Headers: map[string]string{"X-Api-Key": "key-alice"}, Cache: CacheEnabled(time.Minute)},
			want: "|key-alice|||",
		},
		{
			name: "api-key-bob",
			opts: &RequestOptions{URL: "/users", Headers: map[string]string{"X-Api-Key": "key-bob"}, Cache: CacheEnabled(time.Minute)},
			want: "|key-bob|||",
		},
		{
			name: "basic-auth-carol",
			opts: &RequestOptions{URL: "/users", Auth: &Auth{Username: "carol", Password: "pw"}, Cache: CacheEnabled(time.Minute)},
			want: "||Basic " + base64.StdEncoding.EncodeToString([]byte("carol:pw")) + "||",
		},
		{
			name: "query-param",
			opts: &RequestOptions{URL: "/users", Params: map[string]string{"tenant": "q-tenant"}, Cache: CacheEnabled(time.Minute)},
			want: "||||tenant=q-tenant",
		},
		{
			name: "body-query-a-post",
			opts: &RequestOptions{Method: "POST", URL: "/search", Body: "query-a", Cache: CacheEnabled(time.Minute)},
			want: "|||query-a|",
		},
		{
			name: "body-query-b-post",
			opts: &RequestOptions{Method: "POST", URL: "/search", Body: "query-b", Cache: CacheEnabled(time.Minute)},
			want: "|||query-b|",
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			resp, err := client.Request(tc.opts)
			if err != nil {
				t.Fatalf("request: %v", err)
			}
			if string(resp.Body) != tc.want {
				t.Fatalf("identity mismatch:\n got %q\nwant %q", resp.Body, tc.want)
			}
			// A second call must be served from the isolated cache entry.
			hit, err := client.Request(tc.opts)
			if err != nil {
				t.Fatalf("cached request: %v", err)
			}
			if string(hit.Body) != tc.want {
				t.Fatalf("cached response leaked/wrong identity:\n got %q\nwant %q", hit.Body, tc.want)
			}
		})
	}
}

// TestProductionCache_ConcurrentTenantsEachCoalesced combines A1 and A2/I1:
// several tenants each fire 20 concurrent requests at the same URL; every
// tenant key coalesces to exactly one origin call and every response carries
// that tenant's identity.
func TestProductionCache_ConcurrentTenantsEachCoalesced(t *testing.T) {
	gate := make(chan struct{})
	closeGate := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(closeGate)

	var mu sync.Mutex
	callsByTenant := map[string]int32{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant-ID")
		mu.Lock()
		callsByTenant[tenant]++
		mu.Unlock()
		<-gate
		_, _ = w.Write([]byte("payload-for-" + tenant))
	}))
	defer srv.Close()

	cache := NewMemoryCache(nil)
	defer cache.Close()
	client := NewClientWithCache(srv.URL, &CacheConfig{Cache: cache, DefaultTTL: time.Minute})

	tenants := []string{"acme", "globex", "initech", "umbrella", "hooli", "wayne"}
	const perTenant = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	var mismatch atomic.Int32
	for _, tenant := range tenants {
		for i := 0; i < perTenant; i++ {
			wg.Add(1)
			go func(tenant string) {
				defer wg.Done()
				<-start
				resp, err := client.Request(&RequestOptions{
					URL:      "/tenant-data",
					Headers:  map[string]string{"X-Tenant-ID": tenant},
					Cache:    CacheEnabled(time.Minute),
					LogLevel: LevelNone,
				})
				if err != nil {
					t.Errorf("tenant %s request: %v", tenant, err)
					return
				}
				if string(resp.Body) != "payload-for-"+tenant {
					mismatch.Add(1)
					t.Errorf("tenant %s got %q", tenant, resp.Body)
				}
			}(tenant)
		}
	}
	close(start)

	// Wait until every tenant's leader is parked in the handler.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ready := len(callsByTenant) == len(tenants)
		mu.Unlock()
		if ready {
			break
		}
		time.Sleep(time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	closeGate()
	wg.Wait()

	if mismatch.Load() != 0 {
		t.Fatalf("%d responses carried the wrong tenant payload", mismatch.Load())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(callsByTenant) != len(tenants) {
		t.Fatalf("expected calls for %d tenants, saw %v", len(tenants), callsByTenant)
	}
	for _, tenant := range tenants {
		if callsByTenant[tenant] != 1 {
			t.Fatalf("tenant %s triggered %d origin calls, want exactly 1", tenant, callsByTenant[tenant])
		}
	}
}

// TestProductionCache_MaxSizeEvictsOldest is A6 at the MemoryCache level:
// writing beyond MaxSize evicts the oldest CreatedAt entry and the size never
// exceeds the cap, including under concurrent unique-key writes.
func TestProductionCache_MaxSizeEvictsOldest(t *testing.T) {
	const maxSize = 5
	cache := NewMemoryCache(&MemoryCacheOptions{MaxSize: maxSize})
	defer cache.Close()

	base := time.Now().Add(-24 * time.Hour)
	for i := 0; i < maxSize+2; i++ {
		entry := &CacheEntry{
			Body:       []byte(fmt.Sprintf("body-%d", i)),
			StatusCode: http.StatusOK,
			Headers:    http.Header{},
			CreatedAt:  base.Add(time.Duration(i) * time.Hour), // strictly increasing age order
		}
		cache.Set(fmt.Sprintf("key-%d", i), entry, time.Minute)
		if size := cache.Stats().Size; size > maxSize {
			t.Fatalf("size %d exceeded MaxSize %d after key-%d", size, maxSize, i)
		}
	}

	if size := cache.Stats().Size; size != maxSize {
		t.Fatalf("final size = %d, want %d", size, maxSize)
	}
	// key-0 and key-1 are the two oldest and must have been evicted.
	for _, evicted := range []string{"key-0", "key-1"} {
		if got := cache.Get(evicted); got != nil {
			t.Fatalf("%s should have been evicted as oldest, got %+v", evicted, got)
		}
	}
	for i := 2; i < maxSize+2; i++ {
		got := cache.Get(fmt.Sprintf("key-%d", i))
		if got == nil {
			t.Fatalf("key-%d should still be cached", i)
			continue
		}
		if string(got.Body) != fmt.Sprintf("body-%d", i) {
			t.Fatalf("key-%d body = %q", i, got.Body)
		}
	}

	// Concurrent writes of distinct keys must preserve the hard cap.
	cache2 := NewMemoryCache(&MemoryCacheOptions{MaxSize: 64})
	defer cache2.Close()
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cache2.Set(fmt.Sprintf("c-key-%d", i), &CacheEntry{
				Body:       []byte("x"),
				StatusCode: http.StatusOK,
				Headers:    http.Header{},
				CreatedAt:  time.Now(),
			}, time.Minute)
		}(i)
	}
	wg.Wait()
	if size := cache2.Stats().Size; size != 64 {
		t.Fatalf("concurrent capped cache size = %d, want 64", size)
	}
}

// TestProductionCache_MaxSizeEvictionEndToEnd is the real Client+server A6
// path (no cache double): distinct URLs fill a MaxSize=3 cache, the oldest URL
// is evicted and a re-request goes back to the origin.
func TestProductionCache_MaxSizeEvictionEndToEnd(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		id := strings.TrimPrefix(r.URL.Path, "/item/")
		_, _ = fmt.Fprintf(w, "item-%s:call-%d", id, n)
	}))
	defer srv.Close()

	client, cache := prodNewClient(t, srv.URL, 3)

	getItem := func(id string) *Response {
		t.Helper()
		resp, err := client.Request(&RequestOptions{
			URL:   "/item/" + id,
			Cache: CacheEnabled(time.Minute),
		})
		if err != nil {
			t.Fatalf("get item %s: %v", id, err)
		}
		return resp
	}

	for _, id := range []string{"0", "1", "2", "3", "4", "5"} {
		_ = getItem(id)
	}
	if size := cache.Stats().Size; size != 3 {
		t.Fatalf("size after 6 distinct items = %d, want 3", size)
	}
	// /item/0 was the oldest and evicted; re-requesting it must refetch.
	refetched := getItem("0")
	if !strings.Contains(string(refetched.Body), "call-7") {
		t.Fatalf("evicted oldest item was not refetched: %s", refetched.Body)
	}
	// /item/4 and /item/5 are still cached and keep their original call tags.
	if got := getItem("4"); !strings.Contains(string(got.Body), "call-5") {
		t.Fatalf("item 4 should be a cache hit (call-5), got %s", got.Body)
	}
	if got := getItem("5"); !strings.Contains(string(got.Body), "call-6") {
		t.Fatalf("item 5 should be a cache hit (call-6), got %s", got.Body)
	}
}

// prodErrTransport is a RoundTripper that fails every request and counts calls.
// An optional gate holds the leader inside RoundTrip so a burst can be parked
// inside the single-flight window deterministically.
type prodErrTransport struct {
	calls atomic.Int32
	gate  chan struct{}
}

func (t *prodErrTransport) RoundTrip(*http.Request) (*http.Response, error) {
	t.calls.Add(1)
	if t.gate != nil {
		<-t.gate
	}
	return nil, errors.New("prod simulated origin outage")
}

// TestProductionCache_CoalescesOriginFailures ensures a failing origin is also
// coalesced: 200 concurrent misses produce one RoundTrip and all waiters receive
// the leader's error instead of a stampede of retries.
func TestProductionCache_CoalescesOriginFailures(t *testing.T) {
	gate := make(chan struct{})
	closeGate := sync.OnceFunc(func() { close(gate) })
	t.Cleanup(closeGate)
	rt := &prodErrTransport{gate: gate}
	cache := NewMemoryCache(nil)
	defer cache.Close()
	client := &Client{
		HTTPClient:  &http.Client{Transport: rt},
		Logger:      NewLogger(LevelNone),
		CacheConfig: &CacheConfig{Cache: cache, DefaultTTL: time.Minute},
	}

	const n = 200
	opts := &RequestOptions{
		URL:     "http://example.invalid/broken",
		Timeout: 5000,
		Cache:   CacheEnabled(time.Minute),
	}
	_, _, errs, done := prodStartBurst(n, func(int) (*Response, error) {
		return client.Request(opts)
	})
	if !prodWaitForCalls(&rt.calls, 1, 2*time.Second) {
		closeGate()
		<-done
		t.Fatalf("timed out waiting for failing leader; calls=%d", rt.calls.Load())
	}
	time.Sleep(150 * time.Millisecond)
	closeGate()
	<-done

	for i, err := range errs {
		if err == nil || !strings.Contains(err.Error(), "prod simulated origin outage") {
			t.Fatalf("goroutine %d expected coalesced origin error, got %v", i, err)
		}
	}
	if got := rt.calls.Load(); got != 1 {
		t.Fatalf("failing origin calls = %d, want exactly 1", got)
	}
}

// TestProductionCache_SharedOptionsConcurrent is A8 with caching enabled: one
// shared RequestOptions value used by many goroutines against one key is
// race-free and coalesced.
func TestProductionCache_SharedOptionsConcurrent(t *testing.T) {
	srv := newProdBurstServer(t, nil, nil)
	client, _ := prodNewClient(t, srv.URL(), 0)

	shared := &RequestOptions{
		URL:   "/shared",
		Cache: CacheEnabled(time.Minute),
		Headers: map[string]string{
			"X-Shared": "yes",
		},
	}
	const n = 50
	_, responses, errs := prodRunBurst(n, func(int) (*Response, error) {
		return client.Request(shared)
	})
	for i, err := range errs {
		if err != nil {
			t.Fatalf("shared-options goroutine %d: %v", i, err)
		}
		if responses[i] == nil {
			t.Fatalf("goroutine %d nil response", i)
		}
	}
	if got := srv.calls.Load(); got != 1 {
		t.Fatalf("shared options burst produced %d origin calls, want 1", got)
	}
}

// TestProductionCache_HitPathP99Budget is the pure-hit P99 <= 5ms budget.
func TestProductionCache_HitPathP99Budget(t *testing.T) {
	srv := newProdBurstServer(t, nil, nil)
	client, _ := prodNewClient(t, srv.URL(), 0)
	opts := &RequestOptions{URL: "/hit", Cache: CacheEnabled(time.Minute)}
	if _, err := client.Request(opts); err != nil {
		t.Fatalf("warm: %v", err)
	}

	const n = 3000
	durations := make([]time.Duration, n)
	for i := 0; i < n; i++ {
		begin := time.Now()
		resp, err := client.Request(opts)
		durations[i] = time.Since(begin)
		if err != nil {
			t.Fatalf("hit %d: %v", i, err)
		}
		if resp == nil {
			t.Fatalf("hit %d nil response", i)
		}
	}
	p99 := prodPercentile(durations, 0.99)
	p50 := prodPercentile(durations, 0.50)
	t.Logf("pure hit path n=%d p50=%v p99=%v max=%v", n, p50, p99, prodMax(durations))
	if p99 > 5*time.Millisecond {
		t.Fatalf("pure-hit P99 %v exceeds 5ms budget", p99)
	}
	if srv.calls.Load() != 1 {
		t.Fatalf("hit loop triggered %d origin calls, want 1", srv.calls.Load())
	}
}

// TestProductionCache_FlightGroupCoalesces is a fast deterministic unit test of
// the single-flight primitive itself.
func TestProductionCache_FlightGroupCoalesces(t *testing.T) {
	var g flightGroup
	var calls atomic.Int32
	const n = 64
	var wg sync.WaitGroup
	results := make([]int, n)
	errs := make([]error, n)
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			resp, err, leader := g.do("key", func() (*Response, error) {
				calls.Add(1)
				time.Sleep(20 * time.Millisecond)
				return &Response{StatusCode: http.StatusOK, Body: []byte("flight")}, nil
			})
			_ = leader
			if err != nil {
				errs[i] = err
				return
			}
			results[i] = resp.StatusCode
		}(i)
	}
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatalf("flight fn ran %d times, want 1", calls.Load())
	}
	for i, code := range results {
		if code != http.StatusOK {
			t.Fatalf("goroutine %d got status %d (err=%v)", i, code, errs[i])
		}
	}

	// After settlement the flight is gone; a later call leads a new flight.
	g.do("key", func() (*Response, error) {
		calls.Add(1)
		return &Response{StatusCode: http.StatusCreated}, nil
	})
	if calls.Load() != 2 {
		t.Fatalf("post-settlement call should start a new flight, calls=%d", calls.Load())
	}
}
