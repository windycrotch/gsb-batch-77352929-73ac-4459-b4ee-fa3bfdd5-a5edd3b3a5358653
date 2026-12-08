package linear

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-linear/gql"
)

// These tests are the observable acceptance probes for the resilient Linear
// pagination chain. Their names match the task's toolchain probes:
//
//	go test ./linear/... -run TestListPagination -count=5
//	go test ./linear/... -run TestConcurrentPagination -count=5 -bench=.
//	go test ./linear/... -run TestCancelAndRetry -count=5 -race
//	go test ./linear/... -run TestRetryExhaustion -count=5

func assertStringIDs(t *testing.T, got, want []string, label string) {
	t.Helper()
	if reflect.DeepEqual(got, want) {
		return
	}
	first := -1
	n := len(want)
	if len(got) < n {
		n = len(got)
	}
	for i := 0; i < n; i++ {
		if got[i] != want[i] {
			first = i
			break
		}
	}
	gotAt, wantAt := "<missing>", "<missing>"
	if first >= 0 {
		if first < len(got) {
			gotAt = got[first]
		}
		wantAt = want[first]
	}
	t.Fatalf("%s: ordered result mismatch (got %d rows, want %d); first diff at index %d: got=%q want=%q",
		label, len(got), len(want), first, gotAt, wantAt)
}

func maxDuration(samples []time.Duration) time.Duration {
	var m time.Duration
	for _, d := range samples {
		if d > m {
			m = d
		}
	}
	return m
}

// ---------------------------------------------------------------------------
// TestListPagination: complete, stable, ordered multi-page results and
// recovery after transient 429s identical to the fault-free baseline.
// ---------------------------------------------------------------------------

func TestListPagination(t *testing.T) {
	t.Run("complete ordered multi-page walk is stable across repeats", func(t *testing.T) {
		srv := newMockLinearServer(t)
		const total, pageSize = 200, 25 // exactly 8 full pages
		srv.addStream("default", total, "issue-%04d")
		conn := testClient(t, srv, pageSize, fastRetryConfig(), false)

		want := canonicalIDs(total, "issue-%04d")
		for run := 0; run < 3; run++ {
			ids, res, err := runIssueIDStream(context.Background(), conn, pageSize, 0)
			if err != nil {
				t.Fatalf("repeat %d: unexpected error: %v", run, err)
			}
			if res.Termination != TermCompleted {
				t.Fatalf("repeat %d: termination=%s", run, res.Termination)
			}
			if res.Pages != 8 {
				t.Fatalf("repeat %d: pages=%d want 8", run, res.Pages)
			}
			assertStringIDs(t, ids, want, fmt.Sprintf("normal multi-page run %d", run))
		}

		// Three runs x 8 pages; every run must walk the identical cursor
		// sequence in order.
		wantCursors := []string{"", "cur-25", "cur-50", "cur-75", "cur-100", "cur-125", "cur-150", "cur-175"}
		seq := srv.cursorSequence("default")
		if len(seq) != 3*len(wantCursors) {
			t.Fatalf("expected %d requests across 3 runs, got %d (%v)", 3*len(wantCursors), len(seq), seq)
		}
		for run := 0; run < 3; run++ {
			got := seq[run*len(wantCursors) : (run+1)*len(wantCursors)]
			if !reflect.DeepEqual(got, wantCursors) {
				t.Fatalf("run %d cursor sequence mismatch:\ngot  %v\nwant %v", run, got, wantCursors)
			}
		}
		srv.waitIdle(t, time.Second)
	})

	t.Run("non-divisible total keeps stable order", func(t *testing.T) {
		srv := newMockLinearServer(t)
		const total, pageSize = 203, 25 // 9 pages, last page has 3 rows
		srv.addStream("odd", total, "odd-%04d")
		conn := testClient(t, srv, pageSize, fastRetryConfig(), true)
		ctx := withQueryID(context.Background(), "odd")

		ids, res, err := runIssueIDStream(ctx, conn, pageSize, 0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if res.Termination != TermCompleted || res.Pages != 9 {
			t.Fatalf("res=%+v, want completed/9 pages", res)
		}
		assertStringIDs(t, ids, canonicalIDs(total, "odd-%04d"), "non-divisible stream")

		wantCursors := []string{"", "cur-25", "cur-50", "cur-75", "cur-100", "cur-125", "cur-150", "cur-175", "cur-200"}
		if got := srv.cursorSequence("odd"); !reflect.DeepEqual(got, wantCursors) {
			t.Fatalf("cursor sequence mismatch:\ngot  %v\nwant %v", got, wantCursors)
		}
		srv.waitIdle(t, time.Second)
	})

	t.Run("transient 429 recovery matches fault-free result", func(t *testing.T) {
		srv := newMockLinearServer(t)
		const total, pageSize = 120, 20 // 6 pages
		srv.addStream("recovery", total, "rec-%04d")
		// Two 429s on the first page and one on the third page, then success.
		srv.fail429("recovery", "", 2)
		srv.fail429("recovery", "cur-60", 1)

		conn := testClient(t, srv, pageSize, fastRetryConfig(), true)
		ctx := withQueryID(context.Background(), "recovery")
		want := canonicalIDs(total, "rec-%04d")

		ids, res, err := runIssueIDStream(ctx, conn, pageSize, 0)
		if err != nil {
			t.Fatalf("rate-limited query should recover, got error: %v", err)
		}
		if res.Termination != TermCompleted {
			t.Fatalf("termination=%s, want completed", res.Termination)
		}
		assertStringIDs(t, ids, want, "recovered query")

		if got := conn.retryStats.RateLimited.Load(); got != 3 {
			t.Fatalf("RateLimited counter=%d want 3", got)
		}
		if got := conn.retryStats.Retries.Load(); got != 3 {
			t.Fatalf("Retries counter=%d want 3", got)
		}
		if got := srv.statusCount("recovery", http.StatusTooManyRequests); got != 3 {
			t.Fatalf("server saw %d 429 responses, want 3", got)
		}

		// The logical cursor walk is unchanged by retries: retried cursors are
		// simply requested more than once at the same position.
		wantSeq := []string{"", "", "", "cur-20", "cur-40", "cur-60", "cur-60", "cur-80", "cur-100"}
		if got := srv.cursorSequence("recovery"); !reflect.DeepEqual(got, wantSeq) {
			t.Fatalf("retry cursor sequence mismatch:\ngot  %v\nwant %v", got, wantSeq)
		}

		// The script is now exhausted: a second run is fault-free and must yield
		// the identical ordered result (the no-failure baseline).
		ids2, res2, err := runIssueIDStream(ctx, conn, pageSize, 0)
		if err != nil {
			t.Fatalf("fault-free rerun failed: %v", err)
		}
		if res2.Termination != TermCompleted {
			t.Fatalf("rerun termination=%s", res2.Termination)
		}
		assertStringIDs(t, ids2, want, "fault-free baseline rerun")
		if got := conn.retryStats.RateLimited.Load(); got != 3 {
			t.Fatalf("rerun produced extra 429s: RateLimited=%d want 3", got)
		}
		srv.waitIdle(t, time.Second)
	})
}

// ---------------------------------------------------------------------------
// TestConcurrentPagination: 8 cross-page queries share one client with isolated
// cursors/retry state; P95 single-page latency and the 3x concurrency budget.
// ---------------------------------------------------------------------------

func TestConcurrentPagination(t *testing.T) {
	baselineGoroutines := runtime.NumGoroutine()

	// Phase A: eight isolated streams over one shared client, each with its own
	// dataset and its own injected 429s on the same logical page.
	srv := newMockLinearServer(t)
	srv.setLatency(15 * time.Millisecond)

	const streams = 8
	const isoTotal, isoPage = 96, 16 // 6 pages per stream
	for i := 0; i < streams; i++ {
		qid := fmt.Sprintf("iso-%d", i)
		srv.addStream(qid, isoTotal, fmt.Sprintf("iso%d-issue-%%04d", i))
		srv.fail429(qid, "cur-32", 2) // third page: two 429s then recovery
	}
	conn := testClient(t, srv, isoPage, fastRetryConfig(), true)

	type streamOutcome struct {
		ids []string
		res Result
		err error
	}
	outcomes := make([]streamOutcome, streams)
	var wg sync.WaitGroup
	phaseAStart := time.Now()
	for i := 0; i < streams; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := withQueryID(context.Background(), fmt.Sprintf("iso-%d", i))
			ids, res, err := runIssueIDStream(ctx, conn, isoPage, 0)
			outcomes[i] = streamOutcome{ids: ids, res: res, err: err}
		}(i)
	}
	wg.Wait()
	phaseADuration := time.Since(phaseAStart)

	for i := 0; i < streams; i++ {
		o := outcomes[i]
		if o.err != nil {
			t.Fatalf("isolated stream %d failed: %v", i, o.err)
		}
		if o.res.Termination != TermCompleted {
			t.Fatalf("isolated stream %d termination=%s", i, o.res.Termination)
		}
		want := canonicalIDs(isoTotal, fmt.Sprintf("iso%d-issue-%%04d", i))
		assertStringIDs(t, o.ids, want, fmt.Sprintf("isolated concurrent stream %d", i))

		qid := fmt.Sprintf("iso-%d", i)
		wantSeq := []string{"", "cur-16", "cur-32", "cur-32", "cur-32", "cur-48", "cur-64", "cur-80"}
		if got := srv.cursorSequence(qid); !reflect.DeepEqual(got, wantSeq) {
			t.Fatalf("stream %d cursor isolation mismatch:\ngot  %v\nwant %v", i, got, wantSeq)
		}
	}
	if got := conn.retryStats.Retries.Load(); got != int64(streams*2) {
		t.Fatalf("shared retry counter Retries=%d want %d (per-query counts stay isolated in each walk)", got, streams*2)
	}
	if got := conn.retryStats.Exhausted.Load(); got != 0 {
		t.Fatalf("unexpected exhaustion counter=%d", got)
	}
	t.Logf("phase A: 8 isolated cross-page queries (16 injected 429s) completed in %s", phaseADuration)
	srv.waitIdle(t, 2*time.Second)

	// Phase B: performance budgets on the same mock with fixed latency.
	const perfTotal, perfPage = 120, 20 // 6 pages
	srv.addStream("perf", perfTotal, "perf-issue-%04d")
	perfConn := testClient(t, srv, perfPage, fastRetryConfig(), true)
	perfCtx := withQueryID(context.Background(), "perf")

	// Single normal page response latency P95 through the real stack.
	const samples = 40
	latencies := make([]time.Duration, 0, samples)
	for i := 0; i < samples; i++ {
		start := time.Now()
		resp, err := gql.ListIssues(perfCtx, perfConn.client, perfPage, "", true, &gql.IssueFilter{})
		latency := time.Since(start)
		if err != nil {
			t.Fatalf("single-page sample %d failed: %v", i, err)
		}
		if resp == nil || resp.Issues == nil {
			t.Fatalf("single-page sample %d returned nil connection", i)
		}
		latencies = append(latencies, latency)
	}
	p95 := p95Duration(latencies)
	t.Logf("single normal page latency: P95=%s max=%s (mock fixed delay=15ms)", p95, maxDuration(latencies))
	if p95 > 200*time.Millisecond {
		t.Fatalf("single-page P95=%s exceeds 200ms budget", p95)
	}

	// Serial baseline: median of three uncontended full walks (the
	// representative single-query serial cost).
	serialRuns := make([]time.Duration, 0, 3)
	var serialIDs []string
	for i := 0; i < 3; i++ {
		start := time.Now()
		ids, res, err := runIssueIDStream(perfCtx, perfConn, perfPage, 0)
		serialRuns = append(serialRuns, time.Since(start))
		if err != nil {
			t.Fatalf("serial baseline run %d failed: %v", i, err)
		}
		if res.Termination != TermCompleted || len(ids) != perfTotal {
			t.Fatalf("serial baseline run %d bad result: res=%+v rows=%d", i, res, len(ids))
		}
		serialIDs = ids
	}
	serialBaseline := medianDuration(serialRuns)
	assertStringIDs(t, serialIDs, canonicalIDs(perfTotal, "perf-issue-%04d"), "serial baseline")

	// Eight concurrent cross-page queries over the SAME shared client.
	concurrentIDs := make([][]string, streams)
	concurrentErrs := make([]error, streams)
	var wg2 sync.WaitGroup
	concurrentStart := time.Now()
	for i := 0; i < streams; i++ {
		wg2.Add(1)
		go func(i int) {
			defer wg2.Done()
			ids, _, err := runIssueIDStream(perfCtx, perfConn, perfPage, 0)
			concurrentIDs[i] = ids
			concurrentErrs[i] = err
		}(i)
	}
	wg2.Wait()
	concurrentDuration := time.Since(concurrentStart)

	for i := 0; i < streams; i++ {
		if concurrentErrs[i] != nil {
			t.Fatalf("concurrent perf query %d failed: %v", i, concurrentErrs[i])
		}
		assertStringIDs(t, concurrentIDs[i], canonicalIDs(perfTotal, "perf-issue-%04d"),
			fmt.Sprintf("concurrent perf query %d", i))
	}
	ratio := float64(concurrentDuration) / float64(serialBaseline)
	t.Logf("serial median=%v (runs=%v); 8-concurrent wall=%v; ratio=%.2fx (budget <=3x)",
		serialBaseline, serialRuns, concurrentDuration, ratio)
	if concurrentDuration > 3*serialBaseline {
		t.Fatalf("8-concurrent completion %s exceeds 3x serial baseline %s (ratio %.2f)",
			concurrentDuration, serialBaseline, ratio)
	}

	srv.waitIdle(t, 2*time.Second)
	assertGoroutinesSettled(t, baselineGoroutines)
}

func medianDuration(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	for i := 1; i < len(sorted); i++ {
		for j := i; j > 0 && sorted[j] < sorted[j-1]; j-- {
			sorted[j], sorted[j-1] = sorted[j-1], sorted[j]
		}
	}
	return sorted[len(sorted)/2]
}

// ---------------------------------------------------------------------------
// TestCancelAndRetry: cancellation and row truncation stop further requests;
// retry/cancel paths leave no leaked response bodies or hung goroutines.
// Runs under -race in the probe.
// ---------------------------------------------------------------------------

func TestCancelAndRetry(t *testing.T) {
	baselineGoroutines := runtime.NumGoroutine()

	t.Run("pager cancellation prevents the next page request", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		pages := []Page[string]{
			{Nodes: makeRangeIDs("p0", 10), HasNext: true, Cursor: "cur-10"},
			{Nodes: makeRangeIDs("p1", 10), HasNext: true, Cursor: "cur-20"},
			{Nodes: makeRangeIDs("p2", 10), HasNext: false, Cursor: ""},
		}
		var mu sync.Mutex
		var fetchCursors []string
		fetch := func(_ context.Context, cursor string) (Page[string], error) {
			mu.Lock()
			fetchCursors = append(fetchCursors, cursor)
			mu.Unlock()
			idx := 0
			if cursor != "" {
				n, err := parseCursorOffset(cursor)
				if err != nil {
					return Page[string]{}, err
				}
				idx = n / 10
			}
			if idx < 0 || idx >= len(pages) {
				return Page[string]{}, fmt.Errorf("unexpected cursor %q", cursor)
			}
			return pages[idx], nil
		}
		emit := func(_ context.Context, id string) error {
			if id == "p0-09" {
				cancel() // user cancellation arrives while streaming page 1
			}
			return nil
		}

		res, err := Paginate(ctx, PagerConfig{}, fetch, emit)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if res.Termination != TermCancelled {
			t.Fatalf("termination=%s, want cancelled", res.Termination)
		}
		if res.Rows != 10 {
			t.Fatalf("rows=%d want 10 (only the already-fetched page)", res.Rows)
		}
		mu.Lock()
		defer mu.Unlock()
		if !reflect.DeepEqual(fetchCursors, []string{""}) {
			t.Fatalf("a next-page request was issued after cancellation: %v", fetchCursors)
		}
	})

	t.Run("cancellation during 429 backoff stops further retry requests", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.addStream("backoff", 10, "b-%04d")
		srv.fail429("backoff", "", 100) // always 429

		ctx, cancel := context.WithCancel(withQueryID(context.Background(), "backoff"))
		cfg := fastRetryConfig()
		cfg.BaseDelay = 50 * time.Millisecond
		cfg.MaxDelay = 100 * time.Millisecond
		cfg.OnRetry = func(attempt int, _ time.Duration) {
			if attempt == 1 {
				cancel() // cancel while the first backoff wait is pending
			}
		}
		conn := testClient(t, srv, 10, cfg, true)

		ids, res, err := runIssueIDStream(ctx, conn, 10, 0)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if res.Termination != TermCancelled {
			t.Fatalf("termination=%s want cancelled", res.Termination)
		}
		if len(ids) != 0 {
			t.Fatalf("no rows expected, got %d", len(ids))
		}
		recs := srv.requestsFor("backoff")
		if len(recs) != 1 || recs[0].Status != http.StatusTooManyRequests {
			t.Fatalf("expected exactly one 429 request before cancellation, got %+v", recs)
		}
		srv.waitIdle(t, time.Second)
	})

	t.Run("cancellation during in-flight page releases the handler", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.setLatency(250 * time.Millisecond)
		srv.addStream("flight", 50, "f-%04d")

		ctx, cancel := context.WithCancel(withQueryID(context.Background(), "flight"))
		conn := testClient(t, srv, 10, fastRetryConfig(), true)

		done := make(chan struct{})
		var ids []string
		var res Result
		var err error
		go func() {
			ids, res, err = runIssueIDStream(ctx, conn, 10, 0)
			close(done)
		}()

		srv.waitArrival(t, "flight", "", time.Second)
		cancel()

		select {
		case <-done:
		case <-time.After(3 * time.Second):
			t.Fatal("pagination did not return promptly after cancellation")
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("expected context.Canceled, got %v", err)
		}
		if res.Termination != TermCancelled {
			t.Fatalf("termination=%s want cancelled", res.Termination)
		}
		// Exactly one request reached the upstream; cancellation must not cause
		// a retry or a next-page request.
		if got := srv.ArrivalCount("flight"); got != 1 {
			t.Fatalf("upstream arrival count=%d want 1; completed records=%+v", got, srv.requestsFor("flight"))
		}
		srv.waitIdle(t, 2*time.Second)
		_ = ids
	})

	t.Run("row limit truncation stops before the next page", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.addStream("limit", 100, "l-%04d")
		conn := testClient(t, srv, 10, fastRetryConfig(), true)
		ctx := withQueryID(context.Background(), "limit")

		ids, res, err := runIssueIDStream(ctx, conn, 10, 23)
		if err != nil {
			t.Fatalf("row-limit stop must not error: %v", err)
		}
		if res.Termination != TermRowLimit {
			t.Fatalf("termination=%s want row_limit", res.Termination)
		}
		if len(ids) != 23 || res.Rows != 23 {
			t.Fatalf("rows=%d res.Rows=%d want 23", len(ids), res.Rows)
		}
		assertStringIDs(t, ids, canonicalIDs(23, "l-%04d"), "truncated rows")

		// Pages of 10: requests for offsets 0, 10 and 20 only; the page at
		// offset 30 must never be requested after the 23rd row.
		wantCursors := []string{"", "cur-10", "cur-20"}
		if got := srv.cursorSequence("limit"); !reflect.DeepEqual(got, wantCursors) {
			t.Fatalf("row-limit path issued unexpected requests:\ngot  %v\nwant %v", got, wantCursors)
		}
		srv.waitIdle(t, time.Second)
	})

	t.Run("emit ErrRowLimit sentinel stops the walk", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.addStream("sentinel", 100, "s-%04d")
		conn := testClient(t, srv, 10, fastRetryConfig(), true)
		ctx := withQueryID(context.Background(), "sentinel")

		var got []string
		emit := func(_ context.Context, id string) error {
			got = append(got, id)
			if len(got) == 15 {
				return ErrRowLimit // mirrors listEmitter + RowsRemaining == 0
			}
			return nil
		}
		res, err := PaginateConnection(ctx, PagerConfig{}, issuePageFetcher(conn, 10), emit)
		if err != nil {
			t.Fatalf("sentinel stop must be clean: %v", err)
		}
		if res.Termination != TermRowLimit || res.Rows != 15 {
			t.Fatalf("res=%+v want row_limit/15", res)
		}
		assertStringIDs(t, got, canonicalIDs(15, "s-%04d"), "sentinel rows")
		wantCursors := []string{"", "cur-10"}
		if gotCursors := srv.cursorSequence("sentinel"); !reflect.DeepEqual(gotCursors, wantCursors) {
			t.Fatalf("sentinel path cursor mismatch:\ngot  %v\nwant %v", gotCursors, wantCursors)
		}
		srv.waitIdle(t, time.Second)
	})

	assertGoroutinesSettled(t, baselineGoroutines)
}

func makeRangeIDs(prefix string, n int) []string {
	ids := make([]string, n)
	for i := 0; i < n; i++ {
		ids[i] = fmt.Sprintf("%s-%02d", prefix, i)
	}
	return ids
}

func parseCursorOffset(cursor string) (int, error) {
	if cursor == "" {
		return 0, nil
	}
	var n int
	if _, err := fmt.Sscanf(strings.TrimPrefix(cursor, "cur-"), "%d", &n); err != nil {
		return 0, err
	}
	return n, nil
}

// ---------------------------------------------------------------------------
// TestRetryExhaustion: permanent 429 -> exactly 3 retries (4 attempts), bounded
// wait, explicit typed error and a Failed result; never a silent partial.
// ---------------------------------------------------------------------------

func TestRetryExhaustion(t *testing.T) {
	t.Run("first page permanently rate limited", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.addStream("exhaust", 10, "ex-%04d")
		srv.fail429("exhaust", "", 100)

		cfg := fastRetryConfig()
		cfg.BaseDelay = 15 * time.Millisecond
		cfg.MaxDelay = 30 * time.Millisecond
		conn := testClient(t, srv, 10, cfg, true)
		ctx := withQueryID(context.Background(), "exhaust")

		start := time.Now()
		ids, res, err := runIssueIDStream(ctx, conn, 10, 0)
		wall := time.Since(start)

		if err == nil {
			t.Fatal("expected a clear error after retry exhaustion, got nil")
		}
		var rateErr *RateLimitError
		if !errors.As(err, &rateErr) {
			t.Fatalf("expected *RateLimitError, got %T: %v", err, err)
		}
		if rateErr.StatusCode != http.StatusTooManyRequests {
			t.Fatalf("StatusCode=%d want 429", rateErr.StatusCode)
		}
		if rateErr.Retries != DefaultMaxPageRetries || rateErr.Attempts != DefaultMaxPageRetries+1 {
			t.Fatalf("retry accounting wrong: retries=%d attempts=%d (want 3/4)", rateErr.Retries, rateErr.Attempts)
		}
		if rateErr.Waited > DefaultRetryBudget {
			t.Fatalf("total backoff %s exceeds %s budget", rateErr.Waited, DefaultRetryBudget)
		}
		if !strings.Contains(err.Error(), "429") {
			t.Fatalf("error message must explicitly identify HTTP 429: %v", err)
		}
		if res.Termination != TermFailed || res.Rows != 0 || res.Pages != 0 {
			t.Fatalf("exhaustion must terminate as failed with no pages: res=%+v ids=%d", res, len(ids))
		}
		if len(ids) != 0 {
			t.Fatalf("no rows may be returned for a failed first page, got %d", len(ids))
		}
		if got := len(srv.requestsFor("exhaust")); got != DefaultMaxPageRetries+1 {
			t.Fatalf("server received %d requests, want %d (initial + 3 retries)", got, DefaultMaxPageRetries+1)
		}
		if wall > DefaultRetryBudget+500*time.Millisecond {
			t.Fatalf("exhaustion path converged too slowly: %s", wall)
		}
		if got := conn.retryStats.Exhausted.Load(); got != 1 {
			t.Fatalf("Exhausted counter=%d want 1", got)
		}
		srv.waitIdle(t, time.Second)
	})

	t.Run("later page exhaustion fails the whole query", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.addStream("mid", 100, "mid-%04d") // ten pages of ten
		srv.fail429("mid", "cur-30", 100)     // first three pages succeed

		cfg := fastRetryConfig()
		cfg.BaseDelay = 5 * time.Millisecond
		cfg.MaxDelay = 10 * time.Millisecond
		conn := testClient(t, srv, 10, cfg, true)
		ctx := withQueryID(context.Background(), "mid")

		ids, res, err := runIssueIDStream(ctx, conn, 10, 0)
		if err == nil {
			t.Fatal("expected error when a later page exhausts retries")
		}
		var rateErr *RateLimitError
		if !errors.As(err, &rateErr) {
			t.Fatalf("expected *RateLimitError, got %T: %v", err, err)
		}
		if res.Termination != TermFailed {
			t.Fatalf("termination=%s want failed", res.Termination)
		}
		// Three pages at cursors "", cur-10 and cur-20 succeed (30 rows); the
		// page at cursor cur-30 then exhausts retries. The caller receives an
		// error, never a completed/partial-success Result.
		if len(ids) != 30 || res.Rows != 30 || res.Pages != 3 {
			t.Fatalf("partial accounting wrong: ids=%d res=%+v", len(ids), res)
		}
		cur30Requests := 0
		for _, rec := range srv.requestsFor("mid") {
			if rec.Cursor == "cur-30" {
				cur30Requests++
			}
		}
		if cur30Requests != 4 {
			t.Fatalf("failing cursor saw %d requests, want 4", cur30Requests)
		}
		srv.waitIdle(t, time.Second)
	})
}

// TestRetryBudgetPolicy pins the numeric budget invariant and the non-429
// passthrough behavior with an injected (non-sleeping) waiter.
func TestRetryBudgetPolicy(t *testing.T) {
	t.Run("default schedule sums to 700ms within the 2s cap", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.fail429("default", "", 100)

		var sleeps []time.Duration
		cfg := DefaultRetryConfig()
		cfg.Sleeper = func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		}
		rt := &RetryTransport{Base: http.DefaultTransport, Config: cfg}

		req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL(), strings.NewReader(`{"variables":{}}`))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := rt.RoundTrip(req)
		if resp != nil {
			_ = resp.Body.Close()
			t.Fatal("expected nil response after exhaustion")
		}
		var rateErr *RateLimitError
		if !errors.As(err, &rateErr) {
			t.Fatalf("expected *RateLimitError, got %v", err)
		}
		if rateErr.Retries != 3 {
			t.Fatalf("retries=%d want 3", rateErr.Retries)
		}
		if len(sleeps) != 3 {
			t.Fatalf("sleep calls=%d want 3: %v", len(sleeps), sleeps)
		}
		var sum time.Duration
		for _, d := range sleeps {
			sum += d
		}
		if sum != 700*time.Millisecond {
			t.Fatalf("default backoff sum=%s want 700ms (100+200+400)", sum)
		}
		if sum > DefaultRetryBudget {
			t.Fatalf("backoff sum %s exceeds budget %s", sum, DefaultRetryBudget)
		}
	})

	t.Run("budget clamp bounds cumulative wait", func(t *testing.T) {
		srv := newMockLinearServer(t)
		srv.fail429("default", "", 100)

		var sleeps []time.Duration
		cfg := RetryConfig{
			MaxRetries: 3, Budget: 50 * time.Millisecond,
			BaseDelay: 100 * time.Millisecond, MaxDelay: 400 * time.Millisecond,
		}
		cfg.Sleeper = func(_ context.Context, d time.Duration) error {
			sleeps = append(sleeps, d)
			return nil
		}
		rt := &RetryTransport{Base: http.DefaultTransport, Config: cfg}

		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL(), strings.NewReader(`{}`))
		_, err := rt.RoundTrip(req)
		var rateErr *RateLimitError
		if !errors.As(err, &rateErr) {
			t.Fatalf("expected RateLimitError, got %v", err)
		}
		var sum time.Duration
		for _, d := range sleeps {
			sum += d
		}
		if len(sleeps) != 3 {
			t.Fatalf("sleep calls=%d want 3", len(sleeps))
		}
		if sleeps[0] != 50*time.Millisecond {
			t.Fatalf("first delay=%s want clamped 50ms", sleeps[0])
		}
		if sum > 50*time.Millisecond {
			t.Fatalf("cumulative sleep %s exceeds 50ms budget; sleeps=%v", sum, sleeps)
		}
	})

	t.Run("non-429 response is passed through without retry", func(t *testing.T) {
		srv := newMockLinearServer(t)
		// No "default" stream registered -> mock answers 404.
		cfg := fastRetryConfig()
		rt := &RetryTransport{Base: http.DefaultTransport, Config: cfg}

		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, srv.URL(), strings.NewReader(`{}`))
		resp, err := rt.RoundTrip(req)
		if err != nil {
			t.Fatalf("unexpected transport error: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("status=%d want 404 passthrough", resp.StatusCode)
		}
		if got := len(srv.requestsFor("default")); got != 1 {
			t.Fatalf("non-429 response must not be retried; requests=%d", got)
		}
	})
}

// ---------------------------------------------------------------------------
// Benchmark: the 8-query concurrent workload used by the budget probe.
// ---------------------------------------------------------------------------

func BenchmarkConcurrentPagination(b *testing.B) {
	srv := newMockLinearServer(b)
	srv.setLatency(10 * time.Millisecond)
	const total, pageSize, streams = 120, 20, 8
	srv.addStream("bench", total, "bench-issue-%04d")
	conn := testClient(b, srv, pageSize, fastRetryConfig(), true)
	ctx := withQueryID(context.Background(), "bench")

	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		var wg sync.WaitGroup
		errs := make([]error, streams)
		for i := 0; i < streams; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				_, _, errs[i] = runIssueIDStream(ctx, conn, pageSize, 0)
			}(i)
		}
		wg.Wait()
		for i, err := range errs {
			if err != nil {
				b.Fatalf("concurrent benchmark query %d failed: %v", i, err)
			}
		}
	}
}
