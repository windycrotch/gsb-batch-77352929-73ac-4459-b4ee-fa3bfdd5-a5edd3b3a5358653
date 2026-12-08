package server_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/datvietvac-techhub/manifestor/server"
)

const mixedCodecHLS = `#EXTM3U
#EXT-X-VERSION:3
#EXT-X-STREAM-INF:BANDWIDTH=3000000,CODECS="avc1.640028",RESOLUTION=1920x1080
video-avc.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=3500000,CODECS="hvc1.1.2.L120.90",RESOLUTION=1280x720
video-hevc.m3u8
`

// doGet performs a GET and returns status code and body.
func doGet(t *testing.T, url string) (int, string) {
	t.Helper()
	resp, err := ctxGet(t, url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading body: %v", err)
	}
	return resp.StatusCode, string(b)
}

// runConcurrent fires n GETs at url and returns per-request status,
// body, and latency.
func runConcurrent(t *testing.T, n int, url string) ([]int, []string, []time.Duration) {
	t.Helper()
	codes := make([]int, n)
	bodies := make([]string, n)
	lats := make([]time.Duration, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			start := time.Now()
			resp, err := ctxGet(t, url)
			if err != nil {
				t.Errorf("request %d: %v", i, err)
				return
			}
			defer resp.Body.Close()
			b, _ := io.ReadAll(resp.Body)
			codes[i] = resp.StatusCode
			bodies[i] = string(b)
			lats[i] = time.Since(start)
		}(i)
	}
	wg.Wait()
	return codes, bodies, lats
}

func p95(lats []time.Duration) time.Duration {
	sorted := make([]time.Duration, 0, len(lats))
	for _, l := range lats {
		if l > 0 {
			sorted = append(sorted, l)
		}
	}
	if len(sorted) == 0 {
		return 0
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)) * 0.95)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// 200 concurrent identical requests must coalesce to at most 2 upstream
// fetches, all get the same 200 body, and P95 stays under 300ms.
func TestFilterConcurrentSingleFlight(t *testing.T) {
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(50 * time.Millisecond) // guarantee request overlap
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = w.Write([]byte(sampleHLS))
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()

	const n = 200
	codes, bodies, lats := runConcurrent(t, n, srv.URL+"/filter?url="+upstream.URL+"/test.m3u8")

	if got := hits.Load(); got > 2 {
		t.Errorf("upstream received %d requests, want <= 2", got)
	}
	for i := range codes {
		if codes[i] != http.StatusOK {
			t.Errorf("request %d: status %d, want 200", i, codes[i])
		}
		if !strings.Contains(bodies[i], "#EXTM3U") {
			t.Errorf("request %d: body missing manifest:\n%s", i, bodies[i])
		}
	}
	if p := p95(lats); p > 300*time.Millisecond {
		t.Errorf("P95 latency %v exceeds 300ms", p)
	}
}

// When the upstream returns a non-200, every concurrent waiter must get
// the same 502 a lone request would get — never an empty 200.
func TestFilterConcurrentUpstreamError(t *testing.T) {
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(30 * time.Millisecond)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()

	codes, bodies, _ := runConcurrent(t, 50, srv.URL+"/filter?url="+upstream.URL+"/test.m3u8")

	if got := hits.Load(); got > 2 {
		t.Errorf("upstream received %d requests, want <= 2", got)
	}
	for i := range codes {
		if codes[i] != http.StatusBadGateway {
			t.Errorf("request %d: status %d, want 502", i, codes[i])
		}
		if bodies[i] == "" {
			t.Errorf("request %d: empty error body", i)
		}
	}
}

// Unrecognizable upstream content must yield 502 for all waiters.
func TestFilterConcurrentInvalidContent(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		_, _ = w.Write([]byte("NOT_A_MANIFEST"))
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()

	codes, _, _ := runConcurrent(t, 50, srv.URL+"/filter?url="+upstream.URL+"/x.m3u8")
	for i := range codes {
		if codes[i] != http.StatusBadGateway {
			t.Errorf("request %d: status %d, want 502", i, codes[i])
		}
	}
}

// Requests with different filter params must not share results.
func TestFilterDifferentParamsNotShared(t *testing.T) {
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		time.Sleep(50 * time.Millisecond)
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = w.Write([]byte(mixedCodecHLS))
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()

	var wg sync.WaitGroup
	results := make(map[string]string)
	var mu sync.Mutex
	for _, codec := range []string{"h264", "h265"} {
		for i := 0; i < 10; i++ {
			wg.Add(1)
			go func(codec string) {
				defer wg.Done()
				code, body := doGet(t, srv.URL+"/filter?url="+upstream.URL+"/t.m3u8&codec="+codec)
				if code != http.StatusOK {
					t.Errorf("codec=%s: status %d", codec, code)
					return
				}
				mu.Lock()
				if prev, ok := results[codec]; ok && prev != body {
					t.Errorf("codec=%s: inconsistent bodies", codec)
				}
				results[codec] = body
				mu.Unlock()
			}(codec)
		}
	}
	wg.Wait()

	if body := results["h264"]; !strings.Contains(body, "avc1") || strings.Contains(body, "hvc1") {
		t.Errorf("h264 result wrong:\n%s", body)
	}
	if body := results["h265"]; !strings.Contains(body, "hvc1") || strings.Contains(body, "avc1") {
		t.Errorf("h265 result wrong:\n%s", body)
	}
	if got := hits.Load(); got != 2 {
		t.Errorf("upstream received %d requests, want exactly 2 (one per param set)", got)
	}
}

// Different upstream URLs must not share results.
func TestFilterDifferentUpstreamsNotShared(t *testing.T) {
	upA := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=1000000\na.m3u8\n"))
	}))
	defer upA.Close()
	upB := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Millisecond)
		_, _ = w.Write([]byte("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=2000000\nb.m3u8\n"))
	}))
	defer upB.Close()

	srv := newTestServer()
	defer srv.Close()

	var wg sync.WaitGroup
	for i := 0; i < 10; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			_, body := doGet(t, srv.URL+"/filter?url="+upA.URL+"/a.m3u8")
			if !strings.Contains(body, "a.m3u8") || strings.Contains(body, "b.m3u8") {
				t.Errorf("upstream A leaked B result:\n%s", body)
			}
		}()
		go func() {
			defer wg.Done()
			_, body := doGet(t, srv.URL+"/filter?url="+upB.URL+"/b.m3u8")
			if !strings.Contains(body, "b.m3u8") || strings.Contains(body, "a.m3u8") {
				t.Errorf("upstream B leaked A result:\n%s", body)
			}
		}()
	}
	wg.Wait()
}

// After an upstream failure, the next request must re-fetch: a recovered
// upstream serves fresh content. No failure state may stick.
func TestFilterRecoveryAfterFailure(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if fail.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.apple.mpegurl")
		_, _ = w.Write([]byte(sampleHLS))
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()
	url := srv.URL + "/filter?url=" + upstream.URL + "/live.m3u8"

	if code, _ := doGet(t, url); code != http.StatusBadGateway {
		t.Fatalf("failing upstream: got %d, want 502", code)
	}
	fail.Store(false)
	code, body := doGet(t, url)
	if code != http.StatusOK {
		t.Fatalf("recovered upstream: got %d, want 200", code)
	}
	if !strings.Contains(body, "#EXTM3U") {
		t.Errorf("recovered upstream: bad body:\n%s", body)
	}
	if got := hits.Load(); got != 2 {
		t.Errorf("upstream hits = %d, want 2 (each request re-fetches)", got)
	}
}

// A slow upstream must trip the fetch timeout; all waiters get 502
// promptly.
func TestFilterFetchTimeout(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	}))
	defer upstream.Close()

	s := server.New(server.Config{FetchTimeout: 200 * time.Millisecond})
	srv := httptest.NewServer(s)
	defer srv.Close()

	start := time.Now()
	codes, _, _ := runConcurrent(t, 20, srv.URL+"/filter?url="+upstream.URL+"/slow.m3u8")
	elapsed := time.Since(start)

	for i := range codes {
		if codes[i] != http.StatusBadGateway {
			t.Errorf("request %d: status %d, want 502", i, codes[i])
		}
	}
	if elapsed > 2*time.Second {
		t.Errorf("timeout took %v, want prompt 502 after 200ms fetch timeout", elapsed)
	}
}

// Shutdown cancels in-flight upstream fetches; waiters get an explicit
// error and Shutdown returns promptly. New requests get 503.
func TestShutdownCancelsInflight(t *testing.T) {
	upstreamStarted := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(upstreamStarted)
		select {
		case <-r.Context().Done():
		case <-time.After(10 * time.Second):
		}
	}))
	defer upstream.Close()

	s := server.New(server.Config{FetchTimeout: 10 * time.Second})
	srv := httptest.NewServer(s)
	defer srv.Close()

	type result struct {
		code int
		body string
	}
	resCh := make(chan result, 1)
	go func() {
		code, body := doGet(t, srv.URL+"/filter?url="+upstream.URL+"/live.m3u8")
		resCh <- result{code, body}
	}()

	select {
	case <-upstreamStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("upstream fetch never started")
	}

	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Shutdown took %v, want prompt return", elapsed)
	}

	select {
	case res := <-resCh:
		if res.code != http.StatusBadGateway {
			t.Errorf("in-flight request got %d, want 502", res.code)
		}
		if !strings.Contains(res.body, "hutting down") {
			t.Errorf("expected shutdown error body, got %q", res.body)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not complete after Shutdown")
	}

	// New requests after shutdown are rejected.
	code, _ := doGet(t, srv.URL+"/filter?url="+upstream.URL+"/live.m3u8")
	if code != http.StatusServiceUnavailable {
		t.Errorf("post-shutdown request got %d, want 503", code)
	}
}

// A restarted server (new instance) must not retain any failure state:
// the first request re-probes the upstream.
func TestRestartHasNoResidualState(t *testing.T) {
	var fail atomic.Bool
	fail.Store(true)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fail.Load() {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		_, _ = w.Write([]byte(sampleHLS))
	}))
	defer upstream.Close()
	upstreamURL := upstream.URL + "/live.m3u8"

	s1 := httptest.NewServer(server.New(server.Config{}))
	if code, _ := doGet(t, s1.URL+"/filter?url="+upstreamURL); code != http.StatusBadGateway {
		t.Fatalf("first server: got %d, want 502", code)
	}
	s1.Close()

	// "Restart": brand-new server instance, upstream now healthy.
	fail.Store(false)
	s2 := httptest.NewServer(server.New(server.Config{}))
	defer s2.Close()
	code, body := doGet(t, s2.URL+"/filter?url="+upstreamURL)
	if code != http.StatusOK {
		t.Fatalf("restarted server: got %d, want 200", code)
	}
	if !strings.Contains(body, "#EXTM3U") {
		t.Errorf("restarted server: bad body:\n%s", body)
	}
}

// Sequential identical requests each trigger a fresh fetch (results are
// not cached beyond the in-flight window).
func TestFilterNoCrossRequestCaching(t *testing.T) {
	var hits atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		_, _ = w.Write([]byte(fmt.Sprintf("#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=100000%d\nv.m3u8\n", n)))
	}))
	defer upstream.Close()

	srv := newTestServer()
	defer srv.Close()
	url := srv.URL + "/filter?url=" + upstream.URL + "/v.m3u8"

	_, body1 := doGet(t, url)
	_, body2 := doGet(t, url)
	if body1 == body2 {
		t.Errorf("expected fresh content per request, got identical bodies:\n%s", body1)
	}
	if hits.Load() != 2 {
		t.Errorf("upstream hits = %d, want 2", hits.Load())
	}
}
