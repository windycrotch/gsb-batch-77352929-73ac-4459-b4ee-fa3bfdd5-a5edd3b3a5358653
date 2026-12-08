package abuseipdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/turbot/steampipe-plugin-sdk/v6/connection"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin/context_key"
)

const (
	testCheckPayload     = `{"data":{"ipAddress":"1.2.3.4","abuseConfidenceScore":72,"totalReports":5,"countryCode":"US","lastReportedAt":"2026-01-01T00:00:00Z"}}`
	testCheckCidrPayload = `{"data":{"networkAddress":"1.2.3.0","reportedAddress":[{"ipAddress":"1.2.3.4","numReports":4,"abuseConfidenceScore":60}]}}`
	testDenyPayload      = `{"data":[{"ipAddress":"1.2.3.4","abuseConfidenceScore":95,"lastReportedAt":"2026-01-01T00:00:00Z"}]}`
)

// fastRetry keeps test runtimes short while exercising the same code paths.
var fastRetry = RetryPolicy{
	MaxAttempts:  4,
	InitialDelay: 20 * time.Millisecond,
	MaxDelay:     100 * time.Millisecond,
	MaxDuration:  2 * time.Second,
}

type upstream struct {
	server   *httptest.Server
	mu       sync.Mutex
	requests int
	byPath   map[string]int
}

func newUpstream(t *testing.T, handler func(attempt int, w http.ResponseWriter, r *http.Request)) *upstream {
	t.Helper()
	u := &upstream{byPath: map[string]int{}}
	u.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.requests++
		u.byPath[r.URL.Path]++
		attempt := u.byPath[r.URL.Path]
		u.mu.Unlock()
		handler(attempt, w, r)
	}))
	t.Cleanup(u.server.Close)
	return u
}

func (u *upstream) count() int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.requests
}

func (u *upstream) countPath(path string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	return u.byPath[path]
}

func (u *upstream) client(policy RetryPolicy) *abuseipdbClient {
	return &abuseipdbClient{
		HTTPClient: u.server.Client(),
		APIKey:     "test-key",
		BaseURL:    u.server.URL + "/api/v2",
		Retry:      policy,
	}
}

func withLogger(ctx context.Context) context.Context {
	return context.WithValue(ctx, context_key.Logger, hclog.NewNullLogger())
}

func writeJSON(w http.ResponseWriter, payload string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(payload))
}

// successHandler serves a valid payload for every request.
func successHandler(payload string) func(int, http.ResponseWriter, *http.Request) {
	return func(_ int, w http.ResponseWriter, _ *http.Request) { writeJSON(w, payload) }
}

// throttleThenSuccessHandler returns 429 for the first `throttle` requests.
func throttleThenSuccessHandler(throttle int, payload string) func(int, http.ResponseWriter, *http.Request) {
	return func(attempt int, w http.ResponseWriter, _ *http.Request) {
		if attempt <= throttle {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"errors":[{"detail":"rate limit","status":429}]}`))
			return
		}
		writeJSON(w, payload)
	}
}

func alwaysStatus(code int) func(int, http.ResponseWriter, *http.Request) {
	return func(_ int, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = w.Write([]byte(fmt.Sprintf(`{"errors":[{"detail":"upstream failure","status":%d}]}`, code)))
	}
}

// ---- per-table call adapters -------------------------------------------------

type tableFetch struct {
	name    string
	path    string
	payload string
	// call returns a row count on success and the terminal error otherwise.
	call func(ctx context.Context, c *abuseipdbClient) (int, error)
}

var tableFetches = []tableFetch{
	{
		name:    "check_ip",
		path:    "/api/v2/check",
		payload: testCheckPayload,
		call: func(ctx context.Context, c *abuseipdbClient) (int, error) {
			_, err := c.CheckIP(ctx, "1.2.3.4", 90)
			if err != nil {
				return 0, err
			}
			return 1, nil
		},
	},
	{
		name:    "check_cidr",
		path:    "/api/v2/check-block",
		payload: testCheckCidrPayload,
		call: func(ctx context.Context, c *abuseipdbClient) (int, error) {
			data, err := c.CheckCidr(ctx, "1.2.3.0/24", 30)
			if err != nil {
				return 0, err
			}
			// require at least one reported address so a success actually did work
			if len(data) == 0 {
				return 0, nil
			}
			return len(data), nil
		},
	},
	{
		name:    "deny",
		path:    "/api/v2/blacklist",
		payload: testDenyPayload,
		call: func(ctx context.Context, c *abuseipdbClient) (int, error) {
			data, err := c.DenyList(ctx, 90, nil)
			if err != nil {
				return 0, err
			}
			return len(data), nil
		},
	},
}

// TestTablePaths covers the four required terminal paths for each table.
func TestTablePaths(t *testing.T) {
	for _, tc := range tableFetches {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Run("success", func(t *testing.T) {
				u := newUpstream(t, successHandler(tc.payload))
				rows, err := tc.call(withLogger(context.Background()), u.client(fastRetry))
				if err != nil {
					t.Fatalf("expected success, got %v", err)
				}
				if rows == 0 {
					t.Fatalf("expected at least one row")
				}
				if got := u.countPath(tc.path); got != 1 {
					t.Fatalf("expected exactly 1 upstream request, got %d", got)
				}
			})

			t.Run("rate_limit_then_success", func(t *testing.T) {
				u := newUpstream(t, throttleThenSuccessHandler(2, tc.payload))
				rows, err := tc.call(withLogger(context.Background()), u.client(fastRetry))
				if err != nil {
					t.Fatalf("expected success after retry, got %v", err)
				}
				if rows == 0 {
					t.Fatalf("expected at least one row")
				}
				if got := u.countPath(tc.path); got != 3 {
					t.Fatalf("expected 3 upstream requests (2 throttled + 1 success), got %d", got)
				}
			})

			t.Run("retries_exhausted", func(t *testing.T) {
				u := newUpstream(t, alwaysStatus(http.StatusTooManyRequests))
				start := time.Now()
				_, err := tc.call(withLogger(context.Background()), u.client(fastRetry))
				elapsed := time.Since(start)
				if err == nil {
					t.Fatalf("expected an error, got nil")
				}
				if !errors.Is(err, ErrRetryExhausted) {
					t.Fatalf("expected ErrRetryExhausted, got %v", err)
				}
				if errors.Is(err, ErrParseResponse) {
					t.Fatalf("retry exhaustion must not be reported as a parse failure: %v", err)
				}
				var exhausted *RetryExhaustedError
				if !errors.As(err, &exhausted) {
					t.Fatalf("expected *RetryExhaustedError, got %T", err)
				}
				if exhausted.Attempts != fastRetry.MaxAttempts {
					t.Fatalf("expected %d attempts, got %d", fastRetry.MaxAttempts, exhausted.Attempts)
				}
				if exhausted.StatusCode != http.StatusTooManyRequests {
					t.Fatalf("expected status 429, got %d", exhausted.StatusCode)
				}
				if got := u.countPath(tc.path); got != fastRetry.MaxAttempts {
					t.Fatalf("expected %d upstream requests, got %d", fastRetry.MaxAttempts, got)
				}
				if elapsed > 8*time.Second {
					t.Fatalf("retry sequence exceeded 8s budget: %s", elapsed)
				}
			})

			t.Run("parse_failure", func(t *testing.T) {
				u := newUpstream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(`{"this is not valid json`))
				})
				_, err := tc.call(withLogger(context.Background()), u.client(fastRetry))
				if err == nil {
					t.Fatalf("expected a parse error, got nil")
				}
				if !errors.Is(err, ErrParseResponse) {
					t.Fatalf("expected ErrParseResponse, got %v", err)
				}
				if errors.Is(err, ErrRetryExhausted) {
					t.Fatalf("parse failure must not be reported as retry exhaustion: %v", err)
				}
				if got := u.count(); got != 1 {
					t.Fatalf("parse failures must not be retried, saw %d requests", got)
				}
			})

			t.Run("canceled", func(t *testing.T) {
				release := make(chan struct{})
				u := newUpstream(t, func(_ int, w http.ResponseWriter, r *http.Request) {
					select {
					case <-r.Context().Done():
					case <-release:
					}
				})
				defer close(release)

				ctx, cancel := context.WithTimeout(withLogger(context.Background()), 100*time.Millisecond)
				defer cancel()

				start := time.Now()
				_, err := tc.call(ctx, u.client(fastRetry))
				elapsed := time.Since(start)
				if err == nil {
					t.Fatalf("expected cancellation error, got nil")
				}
				if errors.Is(err, ErrRetryExhausted) {
					t.Fatalf("cancellation must not be reported as retry exhaustion: %v", err)
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected context.DeadlineExceeded, got %v", err)
				}
				if elapsed > 500*time.Millisecond {
					t.Fatalf("cancelled query took %s to return", elapsed)
				}

				// After cancellation no further upstream requests may be issued.
				baseline := u.count()
				time.Sleep(500 * time.Millisecond)
				if got := u.count(); got != baseline {
					t.Fatalf("upstream requests continued after cancellation: %d -> %d", baseline, got)
				}
				if baseline != 1 {
					t.Fatalf("expected exactly 1 in-flight request, got %d", baseline)
				}
			})
		})
	}
}

// TestDefaultPolicyFinishesWithinBudget asserts the production defaults give a
// terminal state for a permanently throttled upstream within 8 seconds.
func TestDefaultPolicyFinishesWithinBudget(t *testing.T) {
	u := newUpstream(t, alwaysStatus(http.StatusTooManyRequests))
	client := u.client(RetryPolicy{}) // zero value -> production defaults

	start := time.Now()
	_, err := client.CheckIP(withLogger(context.Background()), "1.2.3.4", 90)
	elapsed := time.Since(start)

	if !errors.Is(err, ErrRetryExhausted) {
		t.Fatalf("expected ErrRetryExhausted, got %v", err)
	}
	if elapsed > 8*time.Second {
		t.Fatalf("default retry budget exceeded 8s: %s", elapsed)
	}
	var exhausted *RetryExhaustedError
	if !errors.As(err, &exhausted) || exhausted.Attempts != defaultRetryPolicy.MaxAttempts {
		t.Fatalf("expected %d attempts, got %v", defaultRetryPolicy.MaxAttempts, err)
	}
}

// TestRetryAfterIsHonoured verifies a Retry-After header delays the retry.
func TestRetryAfterIsHonoured(t *testing.T) {
	u := newUpstream(t, func(attempt int, w http.ResponseWriter, _ *http.Request) {
		if attempt == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		writeJSON(w, testCheckPayload)
	})
	client := u.client(RetryPolicy{MaxAttempts: 3, InitialDelay: 20 * time.Millisecond, MaxDelay: 50 * time.Millisecond, MaxDuration: 3 * time.Second})

	start := time.Now()
	if _, err := client.CheckIP(withLogger(context.Background()), "1.2.3.4", 90); err != nil {
		t.Fatalf("expected success after Retry-After delay, got %v", err)
	}
	if elapsed := time.Since(start); elapsed < 900*time.Millisecond {
		t.Fatalf("expected Retry-After to delay the retry, finished in %s", elapsed)
	}
}

// TestServerErrorIsRetried covers 5xx as a retryable condition.
func TestServerErrorIsRetried(t *testing.T) {
	u := newUpstream(t, func(attempt int, w http.ResponseWriter, _ *http.Request) {
		if attempt == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		writeJSON(w, testDenyPayload)
	})
	client := u.client(fastRetry)
	if _, err := client.DenyList(withLogger(context.Background()), 90, nil); err != nil {
		t.Fatalf("expected success after 5xx retry, got %v", err)
	}
	if got := u.count(); got != 2 {
		t.Fatalf("expected 2 requests, got %d", got)
	}
}

// TestNonRetryableStatus verifies 4xx (other than 429) is not retried, and that
// both API-structured errors and plain bodies surface distinctly.
func TestNonRetryableStatus(t *testing.T) {
	t.Run("api_error_body", func(t *testing.T) {
		u := newUpstream(t, alwaysStatus(http.StatusUnauthorized))
		client := u.client(fastRetry)
		_, err := client.CheckIP(withLogger(context.Background()), "1.2.3.4", 90)
		if err == nil {
			t.Fatalf("expected an error")
		}
		if errors.Is(err, ErrRetryExhausted) {
			t.Fatalf("401 must not be treated as retry exhaustion: %v", err)
		}
		// The API's structured error payload is surfaced as the query error.
		if want := "HTTP 401: upstream failure"; err.Error() != want {
			t.Fatalf("expected %q, got %q", want, err.Error())
		}
		if got := u.count(); got != 1 {
			t.Fatalf("non-retryable status must not be retried, saw %d requests", got)
		}
	})

	t.Run("plain_body", func(t *testing.T) {
		u := newUpstream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("invalid api key"))
		})
		client := u.client(fastRetry)
		_, err := client.CheckIP(withLogger(context.Background()), "1.2.3.4", 90)
		if err == nil {
			t.Fatalf("expected an error")
		}
		var statusErr *UpstreamStatusError
		if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusUnauthorized {
			t.Fatalf("expected UpstreamStatusError 401, got %v", err)
		}
		if got := u.count(); got != 1 {
			t.Fatalf("non-retryable status must not be retried, saw %d requests", got)
		}
	})
}

// ---- connection client reuse -------------------------------------------------

func newConnectionCache(t *testing.T) *connection.ConnectionCache {
	t.Helper()
	cache, err := connection.NewConnectionCache(fmt.Sprintf("test-%s-%d", t.Name(), time.Now().UnixNano()), 100000)
	if err != nil {
		t.Fatalf("failed to create connection cache: %v", err)
	}
	return cache
}

func newQueryData(cache *connection.ConnectionCache) *plugin.QueryData {
	conn := &plugin.Connection{Name: "abuseipdb"}
	conn.SetConfig(abuseipdbConfig{})
	return &plugin.QueryData{
		Connection:      conn,
		ConnectionCache: cache,
		QueryContext:    &plugin.QueryContext{},
		EqualsQuals:     map[string]*proto.QualValue{},
		StreamListItem:  func(context.Context, ...interface{}) {},
	}
}

// TestConnectReusesOneClientUnderConcurrency is the acceptance test for
// "20 concurrent queries on one connection must initialise the client once".
func TestConnectReusesOneClientUnderConcurrency(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "test-key")
	u := newUpstream(t, successHandler(testCheckPayload))
	t.Setenv("ABUSEIPDB_API_URL", u.server.URL+"/api/v2")

	ResetClientInitializations()
	cache := newConnectionCache(t)

	const concurrency = 20
	clients := make([]*abuseipdbClient, concurrency)
	errs := make([]error, concurrency)
	var wg sync.WaitGroup
	start := make(chan struct{})

	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			d := newQueryData(cache)
			clients[i], errs[i] = connect(context.Background(), d)
		}(i)
	}
	close(start)
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("connect[%d] failed: %v", i, err)
		}
		if clients[i] != clients[0] {
			t.Fatalf("connect[%d] returned a different client instance", i)
		}
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected 1 client initialisation, got %d", got)
	}
}

// TestConnectConcurrentQueriesReuseClient also drives real queries so the
// reuse is exercised end to end rather than only at connect().
func TestConnectConcurrentQueriesReuseClient(t *testing.T) {
	t.Setenv("ABUSEIPDB_API_KEY", "test-key")
	u := newUpstream(t, successHandler(testCheckPayload))
	t.Setenv("ABUSEIPDB_API_URL", u.server.URL+"/api/v2")

	ResetClientInitializations()
	cache := newConnectionCache(t)

	const concurrency = 20
	var wg sync.WaitGroup
	errCh := make(chan error, concurrency)
	for i := 0; i < concurrency; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := newQueryData(cache)
			client, err := connect(context.Background(), d)
			if err != nil {
				errCh <- err
				return
			}
			_, err = client.CheckIP(context.Background(), "1.2.3.4", 90)
			errCh <- err
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Fatalf("query failed: %v", err)
		}
	}
	if got := ClientInitializations(); got != 1 {
		t.Fatalf("expected 1 client initialisation for %d concurrent queries, got %d", concurrency, got)
	}
}

// TestNoFaultLatencyBudget samples single-query latency against a healthy local
// upstream and asserts P95 < 300ms.
func TestNoFaultLatencyBudget(t *testing.T) {
	u := newUpstream(t, successHandler(testCheckPayload))
	client := u.client(RetryPolicy{})

	const samples = 30
	latencies := make([]time.Duration, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		if _, err := client.CheckIP(withLogger(context.Background()), "1.2.3.4", 90); err != nil {
			t.Fatalf("sample %d failed: %v", i, err)
		}
		latencies[i] = time.Since(start)
	}
	// simple percentile: sort and take the 95th
	for i := 0; i < len(latencies); i++ {
		for j := i + 1; j < len(latencies); j++ {
			if latencies[j] < latencies[i] {
				latencies[i], latencies[j] = latencies[j], latencies[i]
			}
		}
	}
	p95 := latencies[int(math.Ceil(float64(samples)*0.95))-1]
	if p95 > 300*time.Millisecond {
		t.Fatalf("P95 latency %s exceeds 300ms budget", p95)
	}
}

// TestCancelStopsRetries verifies cancellation during backoff ends the query
// quickly and halts further attempts.
func TestCancelStopsRetries(t *testing.T) {
	var requests atomic.Int64
	u := newUpstream(t, func(_ int, w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	})
	client := u.client(RetryPolicy{MaxAttempts: 10, InitialDelay: time.Second, MaxDelay: 2 * time.Second, MaxDuration: 10 * time.Second})

	ctx, cancel := context.WithCancel(withLogger(context.Background()))
	go func() {
		time.Sleep(100 * time.Millisecond)
		cancel()
	}()

	start := time.Now()
	_, err := client.CheckIP(ctx, "1.2.3.4", 90)
	elapsed := time.Since(start)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled, got %v", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("cancelled query took %s to return", elapsed)
	}

	baseline := requests.Load()
	time.Sleep(500 * time.Millisecond)
	if got := requests.Load(); got != baseline {
		t.Fatalf("upstream requests continued after cancel: %d -> %d", baseline, got)
	}
	if baseline != 1 {
		t.Fatalf("expected exactly 1 in-flight request, got %d", baseline)
	}
}

// ---- hydrate-level coverage ---------------------------------------------------

func seedCache(t *testing.T, cache *connection.ConnectionCache, client *abuseipdbClient) {
	t.Helper()
	if err := cache.Set(context.Background(), connectionCacheKey, client); err != nil {
		t.Fatalf("failed to seed connection cache: %v", err)
	}
}

func hydrateQueryData(cache *connection.ConnectionCache) (*plugin.QueryData, *[]interface{}) {
	d := newQueryData(cache)
	rows := &[]interface{}{}
	d.StreamListItem = func(_ context.Context, items ...interface{}) {
		*rows = append(*rows, items...)
	}
	return d, rows
}

func inetQual(addr, cidr string) *proto.QualValue {
	return &proto.QualValue{Value: &proto.QualValue_InetValue{InetValue: &proto.Inet{Addr: addr, Cidr: cidr}}}
}

type hydrateCase struct {
	name    string
	path    string
	payload string
	qual    map[string]*proto.QualValue
	hydrate func(context.Context, *plugin.QueryData, *plugin.HydrateData) (interface{}, error)
}

var hydrateCases = []hydrateCase{
	{
		name:    "abuseipdb_check_ip",
		path:    "/api/v2/check",
		payload: testCheckPayload,
		qual:    map[string]*proto.QualValue{"ip_address": inetQual("1.2.3.4", "1.2.3.4/32")},
		hydrate: listCheckIP,
	},
	{
		name:    "abuseipdb_check_cidr",
		path:    "/api/v2/check-block",
		payload: testCheckCidrPayload,
		qual:    map[string]*proto.QualValue{"cidr": inetQual("1.2.3.4", "1.2.3.0/24")},
		hydrate: listCheckCidr,
	},
	{
		name:    "abuseipdb_deny",
		path:    "/api/v2/blacklist",
		payload: testDenyPayload,
		qual:    map[string]*proto.QualValue{},
		hydrate: listDeny,
	},
}

// TestHydratesReuseSeededClient covers success, retry-then-success,
// exhaustion and cancellation at table-hydrate level for all three tables.
func TestHydratesReuseSeededClient(t *testing.T) {
	for _, hc := range hydrateCases {
		hc := hc
		t.Run(hc.name, func(t *testing.T) {
			t.Run("success", func(t *testing.T) {
				u := newUpstream(t, successHandler(hc.payload))
				cache := newConnectionCache(t)
				seedCache(t, cache, u.client(fastRetry))
				d, rows := hydrateQueryData(cache)
				d.EqualsQuals = hc.qual

				if _, err := hc.hydrate(withLogger(context.Background()), d, nil); err != nil {
					t.Fatalf("hydrate failed: %v", err)
				}
				if len(*rows) == 0 {
					t.Fatalf("expected streamed rows")
				}
				if got := u.countPath(hc.path); got != 1 {
					t.Fatalf("expected 1 upstream request, got %d", got)
				}
			})

			t.Run("rate_limit_then_success", func(t *testing.T) {
				u := newUpstream(t, throttleThenSuccessHandler(1, hc.payload))
				cache := newConnectionCache(t)
				seedCache(t, cache, u.client(fastRetry))
				d, rows := hydrateQueryData(cache)
				d.EqualsQuals = hc.qual

				if _, err := hc.hydrate(withLogger(context.Background()), d, nil); err != nil {
					t.Fatalf("hydrate failed after retry: %v", err)
				}
				if len(*rows) == 0 {
					t.Fatalf("expected streamed rows")
				}
				if got := u.countPath(hc.path); got != 2 {
					t.Fatalf("expected 2 upstream requests, got %d", got)
				}
			})

			t.Run("retries_exhausted", func(t *testing.T) {
				u := newUpstream(t, alwaysStatus(http.StatusTooManyRequests))
				cache := newConnectionCache(t)
				seedCache(t, cache, u.client(fastRetry))
				d, _ := hydrateQueryData(cache)
				d.EqualsQuals = hc.qual

				_, err := hc.hydrate(withLogger(context.Background()), d, nil)
				if err == nil {
					t.Fatalf("expected hydrate error")
				}
				if !errors.Is(err, ErrRetryExhausted) {
					t.Fatalf("expected ErrRetryExhausted, got %v", err)
				}
			})

			t.Run("canceled", func(t *testing.T) {
				release := make(chan struct{})
				u := newUpstream(t, func(_ int, w http.ResponseWriter, r *http.Request) {
					select {
					case <-r.Context().Done():
					case <-release:
					}
				})
				defer close(release)
				cache := newConnectionCache(t)
				seedCache(t, cache, u.client(fastRetry))
				d, _ := hydrateQueryData(cache)
				d.EqualsQuals = hc.qual

				ctx, cancel := context.WithTimeout(withLogger(context.Background()), 100*time.Millisecond)
				defer cancel()

				_, err := hc.hydrate(ctx, d, nil)
				if err == nil {
					t.Fatalf("expected cancellation error")
				}
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("expected context.DeadlineExceeded, got %v", err)
				}

				baseline := u.count()
				time.Sleep(500 * time.Millisecond)
				if got := u.count(); got != baseline {
					t.Fatalf("upstream requests continued after cancellation: %d -> %d", baseline, got)
				}
			})
		})
	}
}
