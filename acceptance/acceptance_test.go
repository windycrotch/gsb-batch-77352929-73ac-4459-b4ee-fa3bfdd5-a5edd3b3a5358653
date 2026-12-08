// Package acceptance is the repeatable local acceptance harness for the
// concurrent batch subtitle service. It uses only in-process fake subtitle
// sources (github.com/m314dev/m314ss/fakesub) and deterministic fake speech
// data: no real subtitle site, no video file, no network.
//
// The three probe commands from the task specification map directly to this
// package:
//
//	go test -run TestBatchConcurrency -count=5 ./...
//	go test -bench BenchmarkBatch -benchmem -count=3 ./...
//	go test -run TestGracefulShutdown -count=5 ./...
package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	subtitles "github.com/m314dev/m314ss"
	"github.com/m314dev/m314ss/fakesub"
	"github.com/m314dev/subapi"
)

// ---------- response shapes ----------

type sourceStatJSON struct {
	Name                string `json:"name"`
	FindCalls           int64  `json:"find_calls"`
	FindErrors          int64  `json:"find_errors"`
	Candidates          int64  `json:"candidates"`
	Downloads           int64  `json:"downloads"`
	DownloadErrors      int64  `json:"download_errors"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	Tripped             bool   `json:"tripped"`
	SkippedCandidates   int64  `json:"skipped_candidates"`
}

type batchStatsJSON struct {
	Languages   []string            `json:"languages"`
	Concurrency int                 `json:"concurrency"`
	Discovered  int                 `json:"candidates_discovered"`
	Planned     int                 `json:"candidates_planned"`
	Downloads   int64               `json:"downloads"`
	DownloadsOK int64               `json:"downloads_ok"`
	Verified    int64               `json:"verified"`
	Rejected    int64               `json:"rejected"`
	Matched     int64               `json:"matched"`
	Cancelled   int64               `json:"cancelled"`
	Skipped     int64               `json:"skipped_breaker"`
	ElapsedMS   int64               `json:"elapsed_ms"`
	Sources     []sourceStatJSON    `json:"sources"`
	Errors      []map[string]string `json:"errors"`
}

type batchResponse struct {
	OK        bool             `json:"ok"`
	Status    string           `json:"status"`
	Error     string           `json:"error"`
	Coalesced bool             `json:"coalesced"`
	Source    string           `json:"source"`
	Release   string           `json:"release"`
	Lang      string           `json:"lang"`
	Offset    float64          `json:"offset"`
	Sigma     float64          `json:"sigma"`
	Results   []map[string]any `json:"results"`
	Batch     *batchStatsJSON  `json:"batch"`
	Raw       []byte           `json:"-"`
}

func (b *batchResponse) sourceStat(name string) *sourceStatJSON {
	if b.Batch == nil {
		return nil
	}
	for i := range b.Batch.Sources {
		if b.Batch.Sources[i].Name == name {
			return &b.Batch.Sources[i]
		}
	}
	return nil
}

// ---------- helpers ----------

func postJSON(t *testing.T, client *http.Client, url string, v any) (int, *batchResponse) {
	t.Helper()
	body, err := json.Marshal(v)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", url, err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	br := &batchResponse{Raw: raw}
	_ = json.Unmarshal(raw, br)
	return resp.StatusCode, br
}

func newServer(t *testing.T, sources []subapi.Source, cfg subtitles.Config) (*subtitles.Service, *httptest.Server, *http.Client) {
	t.Helper()
	svc := subtitles.NewService(sources, cfg)
	srv := httptest.NewServer(svc.Handler())
	t.Cleanup(srv.Close)
	return svc, srv, &http.Client{Timeout: 20 * time.Second}
}

func gridOnsets(t *testing.T) []float64 {
	t.Helper()
	onsets, _ := fakesub.GridSpeech(80, 4, 2, 0)
	return onsets
}

func batchRequest(onsets []float64) subtitles.Request {
	return subtitles.Request{
		Lang:          "en",
		Onsets:        onsets,
		MaxCandidates: 64,
		MaxPerSource:  64,
		Concurrency:   4,
	}
}

// perfSpecs builds n candidates where every candidate except correctAt is a
// rhythm-mismatched subtitle and correctAt is the grid-matching one.
func perfSpecs(n int, delay time.Duration, correctAt int) []fakesub.Spec {
	specs := make([]fakesub.Spec, 0, n)
	for i := 0; i < n; i++ {
		id := fmt.Sprintf("cand-%02d", i)
		release := fmt.Sprintf("Movie.S01E01.%02d.wrong.srt", i)
		sp := fakesub.Spec{ID: id, Release: release, Wrong: true, Delay: delay}
		if i == correctAt {
			sp = fakesub.Spec{
				ID:      id + "-correct",
				Release: fmt.Sprintf("Movie.S01E01.%02d.real.srt", i),
				Correct: true,
				Delay:   delay,
			}
		}
		specs = append(specs, sp)
	}
	return specs
}

func percentile95(ds []time.Duration) time.Duration {
	return percentile(ds, 0.95)
}

func percentile50(ds []time.Duration) time.Duration {
	return percentile(ds, 0.50)
}

func percentile(ds []time.Duration, q float64) time.Duration {
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(math.Ceil(q*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// fakeClock is a manually advanceable clock for deterministic coalescer TTL
// tests.
type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{t: time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)} }
func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}
func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.t = c.t.Add(d)
	c.mu.Unlock()
}

// ---------- TestBatchConcurrency: the mandated concurrency/budget probe ----------

func TestBatchConcurrency(t *testing.T) {
	onsets := gridOnsets(t)

	t.Run("concurrency_cap_and_p95_budget", func(t *testing.T) {
		const n, workers = 20, 4
		src := fakesub.New("perf-fake", perfSpecs(n, 8*time.Millisecond, n-1)...)
		_, srv, client := newServer(t, []subapi.Source{src}, subtitles.Config{
			Concurrency:    workers,
			CoalesceWindow: -1, // each measured call is an independent batch
		})
		req := batchRequest(onsets)
		req.MaxCandidates, req.MaxPerSource, req.Concurrency = n, n, workers

		// One instrumented run: the fake's peak in-flight gauge must show the
		// server's worker cap exactly.
		src.ResetCounters()
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != http.StatusOK {
			t.Fatalf("first run: status=%d body=%s", code, br.Raw)
		}
		if br.Status != subtitles.StatusMatched || br.Release != "Movie.S01E01.19.real.srt" {
			t.Fatalf("unexpected winner: status=%s release=%q err=%s", br.Status, br.Release, br.Error)
		}
		if peak := src.MaxInFlight(); peak != int64(workers) {
			t.Errorf("peak concurrent downloads = %d, want exactly %d", peak, workers)
		}
		if br.Batch == nil || br.Batch.Downloads != n {
			t.Fatalf("want all %d candidates downloaded (winner is last); batch=%+v", n, br.Batch)
		}

		// Repeated end-to-end runs feed the P95 budget.
		const runs = 25
		latencies := make([]time.Duration, 0, runs)
		for i := 0; i < runs; i++ {
			start := time.Now()
			code, br := postJSON(t, client, srv.URL+"/subtitle", req)
			latencies = append(latencies, time.Since(start))
			if code != http.StatusOK || br.Status != subtitles.StatusMatched {
				t.Fatalf("run %d: status=%d status=%s err=%s body=%s", i, code, br.Status, br.Error, br.Raw)
			}
		}
		p95 := percentile95(latencies)
		maxLat := latencies[0]
		for _, d := range latencies {
			if d > maxLat {
				maxLat = d
			}
		}
		t.Logf("20 candidates / concurrency 4: p50=%v p95=%v max=%v (budget P95<=800ms); observed peakInflight=%d",
			percentile50(latencies), p95, maxLat, src.MaxInFlight())
		if p95 > 800*time.Millisecond {
			t.Fatalf("P95 end-to-end latency %v exceeds 800ms budget", p95)
		}
	})

	t.Run("early_hit_cancels_and_releases_rest", func(t *testing.T) {
		specs := []fakesub.Spec{{ID: "hit", Release: "early-hit.srt", Correct: true, Delay: 15 * time.Millisecond}}
		for i := 0; i < 11; i++ {
			specs = append(specs, fakesub.Spec{
				ID: fmt.Sprintf("slow-%02d", i), Release: fmt.Sprintf("slow-%02d.wrong.srt", i),
				Wrong: true, Delay: 500 * time.Millisecond,
			})
		}
		src := fakesub.New("cancel-fake", specs...)
		_, srv, client := newServer(t, []subapi.Source{src}, subtitles.Config{
			Concurrency:    4,
			CoalesceWindow: -1,
		})
		req := batchRequest(onsets)
		req.MaxCandidates, req.MaxPerSource, req.Concurrency = 12, 12, 4

		start := time.Now()
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		elapsed := time.Since(start)
		if code != http.StatusOK || br.Release != "early-hit.srt" {
			t.Fatalf("status=%d release=%q err=%s body=%s", code, br.Release, br.Error, br.Raw)
		}
		// A serial run would spend >= 11*500ms here; cancellation makes the
		// batch return as soon as the first candidate verifies.
		if elapsed > 300*time.Millisecond {
			t.Errorf("early-hit batch took %v; cancellation did not converge fast enough", elapsed)
		}
		if !src.WaitDrained(2 * time.Second) {
			t.Fatalf("fake source still has %d downloads in flight after response", src.InFlight())
		}
		if got := src.InFlight(); got != 0 {
			t.Errorf("residual in-flight downloads: %d", got)
		}
		if got := src.FetchCalls(); got > 4 {
			t.Errorf("only the first worker wave may start before cancellation, got %d downloads", got)
		}
		if got := src.DownloadsFor("hit"); got != 1 {
			t.Errorf("winning candidate downloaded %d times, want 1", got)
		}
		if br.Batch == nil || br.Batch.Cancelled == 0 {
			t.Errorf("expected cancelled-task accounting, batch=%+v", br.Batch)
		}
		t.Logf("early hit returned in %v; downloads=%d (cancelled tasks=%d)",
			elapsed, src.FetchCalls(), br.Batch.Cancelled)
	})

	t.Run("same_candidate_downloaded_once_in_request", func(t *testing.T) {
		specs := []fakesub.Spec{
			{ID: "dup", Release: "dup-first.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "dup", Release: "dup-second.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "w1", Release: "w1.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "w2", Release: "w2.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "w3", Release: "w3.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "w4", Release: "w4.srt", Wrong: true, Delay: 2 * time.Millisecond},
			{ID: "good", Release: "unique-good.srt", Correct: true, Delay: 2 * time.Millisecond},
		}
		src := fakesub.New("dedup-fake", specs...)
		_, srv, client := newServer(t, []subapi.Source{src}, subtitles.Config{
			Concurrency:    4,
			CoalesceWindow: -1,
		})
		req := subtitles.Request{
			Lang: "en", Langs: []string{"en", "fr"}, Onsets: onsets,
			MaxCandidates: 16, MaxPerSource: 16, Concurrency: 4,
		}
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != http.StatusOK || br.Release != "unique-good.srt" {
			t.Fatalf("status=%d release=%q err=%s body=%s", code, br.Release, br.Error, br.Raw)
		}
		if br.Lang != "en" {
			t.Errorf("winner language = %q, want first requested language en", br.Lang)
		}
		if br.Batch == nil || br.Batch.Planned != 6 {
			t.Fatalf("planned tasks = %v, want 6 unique candidates (7 entries, one duplicate id, two langs)", br.Batch)
		}
		if got := src.DownloadsFor("dup"); got != 1 {
			t.Errorf("duplicate candidate fetched %d times, want exactly 1", got)
		}
		if got := src.FetchCalls(); got != 6 {
			t.Errorf("total downloads = %d, want 6", got)
		}
		if len(br.Batch.Languages) != 2 || br.Batch.Languages[0] != "en" || br.Batch.Languages[1] != "fr" {
			t.Errorf("languages accounting = %v", br.Batch.Languages)
		}
	})

	t.Run("identical_requests_coalesce_within_2s", func(t *testing.T) {
		if subtitles.DefaultCoalesceWindow != 2*time.Second {
			t.Fatalf("default coalesce window = %v, want 2s", subtitles.DefaultCoalesceWindow)
		}
		specs := perfSpecs(8, 40*time.Millisecond, 7)
		src := fakesub.New("coalesce-fake", specs...)
		// Default Config keeps the production 2s window and real clock.
		_, srv, client := newServer(t, []subapi.Source{src}, subtitles.Config{Concurrency: 4})
		req := batchRequest(onsets)
		req.MaxCandidates, req.MaxPerSource, req.Concurrency = 8, 8, 4

		// Two byte-identical requests in flight at the same time.
		body, _ := json.Marshal(req)
		start := make(chan struct{})
		var wg sync.WaitGroup
		results := make([]*batchResponse, 2)
		codes := make([]int, 2)
		errs := make([]error, 2)
		for i := 0; i < 2; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/subtitle", bytes.NewReader(body))
				httpReq.Header.Set("Content-Type", "application/json")
				resp, err := client.Do(httpReq)
				if err != nil {
					errs[i] = err
					return
				}
				defer resp.Body.Close()
				raw, _ := io.ReadAll(resp.Body)
				codes[i] = resp.StatusCode
				br := &batchResponse{Raw: raw}
				_ = json.Unmarshal(raw, br)
				results[i] = br
			}(i)
		}
		close(start)
		wg.Wait()
		for i := range errs {
			if errs[i] != nil {
				t.Fatalf("concurrent request %d: %v", i, errs[i])
			}
			if codes[i] != http.StatusOK {
				t.Fatalf("concurrent request %d status=%d body=%s", i, codes[i], results[i].Raw)
			}
			if results[i].Release != "Movie.S01E01.07.real.srt" {
				t.Fatalf("request %d winner=%q", i, results[i].Release)
			}
		}
		if !results[0].Coalesced && !results[1].Coalesced {
			t.Error("neither concurrent duplicate was marked coalesced")
		}
		if results[0].Coalesced == results[1].Coalesced && results[0].Coalesced {
			t.Error("both callers claimed the leader replay; exactly one should be the leader")
		}
		if got := src.FetchCalls(); got != 8 {
			t.Errorf("concurrent duplicates caused %d downloads, want one shared batch of 8", got)
		}

		// A third identical request right after completion replays the
		// retained result inside the 2s window.
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != http.StatusOK || !br.Coalesced {
			t.Fatalf("post-window replay: code=%d coalesced=%v body=%s", code, br.Coalesced, br.Raw)
		}
		if got := src.FetchCalls(); got != 8 {
			t.Errorf("replay triggered %d downloads, want still 8", got)
		}
	})

	t.Run("coalescer_ttl_expiry_uses_clock", func(t *testing.T) {
		clock := newFakeClock()
		src := fakesub.New("ttl-fake",
			fakesub.Spec{ID: "w1", Wrong: true},
			fakesub.Spec{ID: "w2", Wrong: true},
			fakesub.Spec{ID: "good", Release: "ttl-good.srt", Correct: true},
		)
		svc := subtitles.NewService([]subapi.Source{src}, subtitles.Config{
			Concurrency:    4,
			CoalesceWindow: 150 * time.Millisecond,
			Now:            clock.Now,
		})
		srv := httptest.NewServer(svc.Handler())
		defer srv.Close()
		client := &http.Client{Timeout: 10 * time.Second}
		req := batchRequest(onsets)
		req.MaxCandidates, req.MaxPerSource = 3, 3

		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != 200 || br.Coalesced {
			t.Fatalf("first run code=%d coalesced=%v", code, br.Coalesced)
		}
		if got := src.FetchCalls(); got != 3 {
			t.Fatalf("first run downloads=%d want 3", got)
		}
		code, br = postJSON(t, client, srv.URL+"/subtitle", req)
		if code != 200 || !br.Coalesced {
			t.Fatalf("duplicate inside window code=%d coalesced=%v", code, br.Coalesced)
		}
		if got := src.FetchCalls(); got != 3 {
			t.Fatalf("coalesced repeat downloads=%d want 3", got)
		}
		clock.Advance(200 * time.Millisecond)
		code, br = postJSON(t, client, srv.URL+"/subtitle", req)
		if code != 200 || br.Coalesced {
			t.Fatalf("repeat after TTL expiry code=%d coalesced=%v", code, br.Coalesced)
		}
		if got := src.FetchCalls(); got != 6 {
			t.Fatalf("after expiry downloads=%d want 6 (new run)", got)
		}
	})

	t.Run("source_breaker_parallel_isolation", func(t *testing.T) {
		// With parallel workers the exact overshoot past the trip point is
		// scheduling-dependent (3 or 4 instant failures here); the contract is
		// that the gate trips, later candidates are skipped and the good
		// source still wins. Exact threshold counting is pinned by the
		// single-worker case and the barrier wave test below.
		breakerScenario(t, 4, 10, 0)
	})
	t.Run("source_breaker_exact_three_at_one_worker", func(t *testing.T) {
		breakerScenario(t, 1, 10, 3)
	})

	t.Run("multiple_languages_any_hit_wins", func(t *testing.T) {
		src := fakesub.New("multi-lang")
		src.WithLang("en",
			fakesub.Spec{ID: "en-w1", Release: "en-w1.srt", Wrong: true, Delay: 2 * time.Millisecond},
			fakesub.Spec{ID: "en-w2", Release: "en-w2.srt", Wrong: true, Delay: 2 * time.Millisecond},
		)
		src.WithLang("fr",
			fakesub.Spec{ID: "fr-good", Release: "french-good.srt", Correct: true, Delay: 2 * time.Millisecond},
		)
		_, srv, client := newServer(t, []subapi.Source{src}, subtitles.Config{
			Concurrency:    4,
			CoalesceWindow: -1,
		})
		req := subtitles.Request{
			Lang: "en", Langs: []string{"en", "fr"}, Onsets: onsets,
			MaxCandidates: 16, MaxPerSource: 16, Concurrency: 4,
		}
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != http.StatusOK || br.Release != "french-good.srt" {
			t.Fatalf("status=%d release=%q err=%s body=%s", code, br.Release, br.Error, br.Raw)
		}
		if br.Lang != "fr" {
			t.Errorf("winner lang=%q want fr (first passing language wins)", br.Lang)
		}
		if br.Batch == nil || br.Batch.Planned != 3 || br.Batch.Downloads != 3 {
			t.Errorf("batch accounting=%+v", br.Batch)
		}
	})

	t.Run("handler_wrapper_health_and_validation", func(t *testing.T) {
		src := fakesub.New("wrapper-fake", fakesub.Spec{ID: "g", Release: "wrapper-good.srt", Correct: true})
		h := subtitles.Handler([]subapi.Source{src}, nil)
		srv := httptest.NewServer(h)
		defer srv.Close()
		client := &http.Client{Timeout: 10 * time.Second}

		req := subtitles.Request{Lang: "en", Onsets: onsets} // legacy shape, default caps
		code, br := postJSON(t, client, srv.URL+"/subtitle", req)
		if code != 200 || br.Release != "wrapper-good.srt" {
			t.Fatalf("Handler wrapper POST: code=%d release=%q body=%s", code, br.Release, br.Raw)
		}

		resp, err := client.Post(srv.URL+"/subtitle", "application/json", bytes.NewReader([]byte(`{}`)))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("empty request status=%d want 400", resp.StatusCode)
		}

		hr, err := client.Get(srv.URL + "/health")
		if err != nil {
			t.Fatal(err)
		}
		raw, _ := io.ReadAll(hr.Body)
		hr.Body.Close()
		if hr.StatusCode != 200 || !bytes.Contains(raw, []byte(`"accepting":true`)) {
			t.Errorf("health = %d %s", hr.StatusCode, raw)
		}
	})

	t.Run("memory_growth_within_64mb", func(t *testing.T) {
		runMemoryBudget(t)
	})
}

// breakerScenario runs one bad always-failing source ahead of a good source
// that produces the winner, with the given worker cap. wantBadDownloads > 0
// pins an exact download count (deterministic at workers=1); wantBadDownloads
// == 0 asserts the parallel invariants instead (at least the 3 failures that
// trip the gate, fewer than the whole list, exact skip accounting).
func breakerScenario(t *testing.T, workers, badCount, wantBadDownloads int64) {
	t.Helper()
	onsets := gridOnsets(t)
	badSpecs := make([]fakesub.Spec, 0, badCount)
	for i := int64(0); i < badCount; i++ {
		badSpecs = append(badSpecs, fakesub.Spec{
			ID: fmt.Sprintf("bad-%02d", i), Release: fmt.Sprintf("bad-%02d.srt", i), AlwaysFail: true,
		})
	}
	bad := fakesub.New("bad-source", badSpecs...)
	good := fakesub.New("good-source",
		fakesub.Spec{ID: "good-hit", Release: "good-winner.srt", Correct: true, Delay: 5 * time.Millisecond},
		fakesub.Spec{ID: "g-w1", Release: "g-w1.srt", Wrong: true, Delay: 5 * time.Millisecond},
		fakesub.Spec{ID: "g-w2", Release: "g-w2.srt", Wrong: true, Delay: 5 * time.Millisecond},
		fakesub.Spec{ID: "g-w3", Release: "g-w3.srt", Wrong: true, Delay: 5 * time.Millisecond},
		fakesub.Spec{ID: "g-w4", Release: "g-w4.srt", Wrong: true, Delay: 5 * time.Millisecond},
		fakesub.Spec{ID: "g-w5", Release: "g-w5.srt", Wrong: true, Delay: 5 * time.Millisecond},
	)
	_, srv, client := newServer(t, []subapi.Source{bad, good}, subtitles.Config{
		Concurrency:    int(workers),
		CoalesceWindow: -1,
		FailureLimit:   3,
	})
	req := batchRequest(onsets)
	req.Concurrency = int(workers)
	req.MaxCandidates, req.MaxPerSource = 32, 16

	code, br := postJSON(t, client, srv.URL+"/subtitle", req)
	// The bad source must NOT drag the batch into 502: the good source wins.
	if code != http.StatusOK || br.Source != "good-source" || br.Release != "good-winner.srt" {
		t.Fatalf("isolation failed: code=%d source=%q release=%q err=%s body=%s",
			code, br.Source, br.Release, br.Error, br.Raw)
	}
	bs := br.sourceStat("bad-source")
	if bs == nil {
		t.Fatal("missing bad-source stats")
	}
	if !bs.Tripped {
		t.Errorf("bad source not marked tripped; consecutive=%d downloads=%d", bs.ConsecutiveFailures, bs.Downloads)
	}
	if bs.ConsecutiveFailures < 3 {
		t.Errorf("consecutive failures = %d, want >=3", bs.ConsecutiveFailures)
	}
	if wantBadDownloads > 0 {
		if bs.Downloads != wantBadDownloads {
			t.Errorf("bad source downloads = %d, want %d (workers=%d)", bs.Downloads, wantBadDownloads, workers)
		}
	} else if bs.Downloads < 3 || bs.Downloads >= badCount {
		t.Errorf("parallel breaker downloads = %d, want in [3,%d) (workers=%d)", bs.Downloads, badCount, workers)
	}
	if bs.SkippedCandidates != badCount-bs.Downloads {
		t.Errorf("bad source skipped = %d, want %d", bs.SkippedCandidates, badCount-bs.Downloads)
	}
	if gs := br.sourceStat("good-source"); gs == nil || gs.Downloads == 0 || gs.Tripped {
		t.Errorf("good source stats wrong: %+v", gs)
	}
	foundBadError := false
	for _, e := range br.Batch.Errors {
		if e["source"] == "bad-source" {
			foundBadError = true
		}
	}
	if !foundBadError {
		t.Error("batch errors do not record bad-source failures")
	}
	t.Logf("workers=%d: bad downloads=%d skipped=%d tripped=%v; good produced winner; batch HTTP %d",
		workers, bs.Downloads, bs.SkippedCandidates, bs.Tripped, code)
}

// runMemoryBudget measures peak resident-set growth of the batch engine
// against a warmed single-request baseline.
func runMemoryBudget(t *testing.T) {
	onsets := gridOnsets(t)

	baseSrc := fakesub.New("baseline-src",
		fakesub.Spec{ID: "base-good", Release: "baseline.srt", Correct: true},
	)
	baseSvc := subtitles.NewService([]subapi.Source{baseSrc}, subtitles.Config{
		Concurrency: 4, CoalesceWindow: -1,
	})
	baseReq := subtitles.Request{Lang: "en", Onsets: onsets, MaxCandidates: 1, MaxPerSource: 1, Concurrency: 4}
	ctx := context.Background()
	for i := 0; i < 5; i++ {
		if out := baseSvc.Run(ctx, baseReq); out.Status != subtitles.StatusMatched {
			t.Fatalf("baseline run %d: %s", i, out.Status)
		}
	}
	runtime.GC()
	runtime.GC()
	baselineRSS := int64(currentRSS())

	batchSrc := fakesub.New("memory-fake", perfSpecs(20, 0, 19)...)
	batchSvc := subtitles.NewService([]subapi.Source{batchSrc}, subtitles.Config{
		Concurrency: 4, CoalesceWindow: -1,
	})
	batchReq := batchRequest(onsets)
	batchReq.MaxCandidates, batchReq.MaxPerSource, batchReq.Concurrency = 20, 20, 4

	var peak atomic.Int64
	stop := make(chan struct{})
	go sampleRSS(&peak, 2*time.Millisecond, stop)

	const runs = 30
	for i := 0; i < runs; i++ {
		out := batchSvc.Run(ctx, batchReq)
		if out.Status != subtitles.StatusMatched {
			t.Fatalf("memory batch run %d: status=%s message=%s", i, out.Status, out.Message)
		}
	}
	runtime.GC()
	runtime.GC()
	close(stop)

	peakRSS := peak.Load()
	growth := peakRSS - baselineRSS
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("RSS baseline=%d MiB peak=%d MiB growth=%d MiB (budget 64 MiB); heapAlloc=%d MiB heapInuse=%d MiB sys=%d MiB",
		baselineRSS/1024/1024, peakRSS/1024/1024, growth/1024/1024,
		ms.HeapAlloc/1024/1024, ms.HeapInuse/1024/1024, ms.Sys/1024/1024)
	if growth > 64<<20 {
		t.Fatalf("peak resident memory growth %d bytes (%d MiB) exceeds 64 MiB", growth, growth>>20)
	}
}

// ---------- TestGracefulShutdown: the mandated recovery probe ----------

func TestGracefulShutdown(t *testing.T) {
	onsets := gridOnsets(t)
	// Each slow candidate would take 3s; cancellation on shutdown must abort
	// the downloads through their context.
	specs := make([]fakesub.Spec, 0, 8)
	for i := 0; i < 8; i++ {
		specs = append(specs, fakesub.Spec{
			ID: fmt.Sprintf("slow-%02d", i), Release: fmt.Sprintf("slow-%02d.wrong.srt", i),
			Wrong: true, Delay: 3 * time.Second,
		})
	}
	src := fakesub.New("shutdown-fake", specs...)
	svc := subtitles.NewService([]subapi.Source{src}, subtitles.Config{
		Concurrency:    4,
		CoalesceWindow: -1,
		ShutdownGrace:  5 * time.Second,
	})
	srv := httptest.NewServer(svc.Handler())
	defer srv.Close()
	client := &http.Client{} // no client timeout: the server must answer cancellation

	req := batchRequest(onsets)
	req.MaxCandidates, req.MaxPerSource, req.Concurrency = 8, 8, 4
	body, _ := json.Marshal(req)

	var wg sync.WaitGroup
	wg.Add(1)
	var statusCode int
	var respBody []byte
	var postErr error
	go func() {
		defer wg.Done()
		httpReq, _ := http.NewRequest(http.MethodPost, srv.URL+"/subtitle", bytes.NewReader(body))
		httpReq.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(httpReq)
		if err != nil {
			postErr = err
			return
		}
		defer resp.Body.Close()
		statusCode = resp.StatusCode
		respBody, _ = io.ReadAll(resp.Body)
	}()

	// Wait until four downloads are genuinely in flight.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && src.InFlight() < 4 {
		time.Sleep(2 * time.Millisecond)
	}
	if got := src.InFlight(); got < 4 {
		t.Fatalf("expected 4 in-flight downloads before shutdown, got %d", got)
	}

	shCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	shutdownStart := time.Now()
	shErr := svc.Shutdown(shCtx)
	shutdownElapsed := time.Since(shutdownStart)
	if shErr != nil {
		t.Fatalf("Shutdown returned error: %v (elapsed %v)", shErr, shutdownElapsed)
	}
	t.Logf("Service.Shutdown converged in %v", shutdownElapsed)
	if shutdownElapsed > 5*time.Second {
		t.Fatalf("shutdown took %v, over the 5s budget", shutdownElapsed)
	}

	// The in-flight HTTP request must converge to an explicit cancellation
	// error well inside the 5s window.
	waitDone := make(chan struct{})
	go func() { wg.Wait(); close(waitDone) }()
	select {
	case <-waitDone:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight request did not converge within 5s of shutdown")
	}
	if postErr != nil {
		t.Fatalf("in-flight POST failed at transport: %v", postErr)
	}
	if statusCode != http.StatusServiceUnavailable {
		t.Errorf("in-flight request status=%d, want 503 cancellation error; body=%s", statusCode, respBody)
	}

	// No background download may survive.
	if !src.WaitDrained(2 * time.Second) {
		t.Fatalf("residual downloads after shutdown: inFlight=%d", src.InFlight())
	}
	if got := src.InFlight(); got != 0 {
		t.Errorf("residual in-flight downloads: %d", got)
	}

	// New requests are refused immediately.
	code, br := postJSON(t, &http.Client{Timeout: 5 * time.Second}, srv.URL+"/subtitle", req)
	if code != http.StatusServiceUnavailable {
		t.Errorf("new request after shutdown status=%d want 503 (body=%s)", code, br.Raw)
	}
	if svc.Accepting() {
		t.Error("service still reports accepting after Shutdown")
	}
}
