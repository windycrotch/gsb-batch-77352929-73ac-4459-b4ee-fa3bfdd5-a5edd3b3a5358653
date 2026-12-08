package linear

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-linear/gql"
)

// This file provides the local simulated Linear upstream used by the
// pagination acceptance tests: an httptest server with deterministic
// cursor-paginated datasets, configurable fixed latency and programmable
// HTTP 429 scripts per (stream, cursor). It also provides the shared test
// driver that runs the REAL generated gql.ListIssues call through the
// production retry-aware client and the generic Paginate engine.

// queryIDContextKey carries a logical stream id so one shared client can drive
// several isolated mock datasets concurrently.
type queryIDContextKey struct{}

func withQueryID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, queryIDContextKey{}, id)
}

// queryIDTransport injects X-Query-Id from the context into each request. It is
// the innermost transport in tests; the production chain is
// RetryTransport -> authedTransport -> queryIDTransport -> DefaultTransport.
type queryIDTransport struct {
	Base http.RoundTripper
}

func (t *queryIDTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if id, ok := req.Context().Value(queryIDContextKey{}).(string); ok && id != "" {
		req.Header.Set("X-Query-Id", id)
	}
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	return base.RoundTrip(req)
}

type mockRequestRecord struct {
	QueryID string
	Cursor  string
	First   int
	Status  int
}

type arrivalEvent struct {
	QueryID string
	Cursor  string
}

// mockLinearServer is the deterministic fake upstream.
type mockLinearServer struct {
	tb     testing.TB
	server *httptest.Server

	mu          sync.Mutex
	streams     map[string][]string
	rateScripts map[string]map[string]int // qid -> cursor -> remaining 429 responses
	requests    []mockRequestRecord
	arrivals    map[string]int // requests that reached the handler, including canceled ones
	latency     time.Duration

	inflight  atomic.Int64
	handlerWg sync.WaitGroup
	arrived   chan arrivalEvent
}

func newMockLinearServer(tb testing.TB) *mockLinearServer {
	m := &mockLinearServer{
		tb:          tb,
		streams:     map[string][]string{},
		rateScripts: map[string]map[string]int{},
		arrivals:    map[string]int{},
		arrived:     make(chan arrivalEvent, 4096),
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	tb.Cleanup(m.server.Close)
	return m
}

func (m *mockLinearServer) URL() string { return m.server.URL }

func (m *mockLinearServer) setLatency(d time.Duration) {
	m.mu.Lock()
	m.latency = d
	m.mu.Unlock()
}

// addStream registers a deterministic ordered dataset of n ids; pattern is a
// fmt pattern with one integer verb, e.g. "q0-issue-%04d".
func (m *mockLinearServer) addStream(qid string, n int, pattern string) {
	items := make([]string, n)
	for i := 0; i < n; i++ {
		items[i] = fmt.Sprintf(pattern, i)
	}
	m.mu.Lock()
	m.streams[qid] = items
	m.mu.Unlock()
}

// fail429 programs times consecutive 429 responses for the given stream and
// cursor before normal responses resume.
func (m *mockLinearServer) fail429(qid, cursor string, times int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.rateScripts[qid] == nil {
		m.rateScripts[qid] = map[string]int{}
	}
	m.rateScripts[qid][cursor] += times
}

func (m *mockLinearServer) requestsFor(qid string) []mockRequestRecord {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]mockRequestRecord, 0, len(m.requests))
	for _, r := range m.requests {
		if r.QueryID == qid {
			out = append(out, r)
		}
	}
	return out
}

func (m *mockLinearServer) cursorSequence(qid string) []string {
	recs := m.requestsFor(qid)
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, r.Cursor)
	}
	return out
}

func (m *mockLinearServer) statusCount(qid string, status int) int {
	count := 0
	for _, r := range m.requestsFor(qid) {
		if r.Status == status {
			count++
		}
	}
	return count
}

// ArrivalCount counts requests that reached the handler for qid, including
// requests the client canceled while the handler was sleeping.
func (m *mockLinearServer) ArrivalCount(qid string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.arrivals[qid]
}

func (m *mockLinearServer) noteArrival(qid string) {
	m.mu.Lock()
	m.arrivals[qid]++
	m.mu.Unlock()
}

// waitArrival blocks until an arrival event matching qid/cursor is observed.
func (m *mockLinearServer) waitArrival(t *testing.T, qid, cursor string, timeout time.Duration) {
	t.Helper()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	for {
		select {
		case ev := <-m.arrived:
			if ev.QueryID == qid && ev.Cursor == cursor {
				return
			}
		case <-timer.C:
			t.Fatalf("mock server: timed out waiting for arrival qid=%q cursor=%q; records=%+v",
				qid, cursor, m.requestsFor(qid))
		}
	}
}

// waitIdle polls until no handler goroutine is in flight, proving responses
// and connections are released after termination paths.
func (m *mockLinearServer) waitIdle(t *testing.T, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if m.inflight.Load() == 0 {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("mock server: %d handler(s) still in flight after %s", m.inflight.Load(), timeout)
}

func cursorOffset(cursor string) int {
	if cursor == "" {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimPrefix(cursor, "cur-"))
	if err != nil || n < 0 {
		return -1
	}
	return n
}

func (m *mockLinearServer) record(qid, cursor string, first, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, mockRequestRecord{
		QueryID: qid, Cursor: cursor, First: first, Status: status,
	})
}

func (m *mockLinearServer) handle(w http.ResponseWriter, r *http.Request) {
	m.inflight.Add(1)
	m.handlerWg.Add(1)
	defer func() {
		m.handlerWg.Done()
		m.inflight.Add(-1)
	}()

	qid := r.Header.Get("X-Query-Id")
	if qid == "" {
		qid = "default"
	}
	m.noteArrival(qid)

	var payload struct {
		Variables struct {
			After string `json:"after"`
			First int    `json:"first"`
		} `json:"variables"`
	}
	raw, _ := io.ReadAll(r.Body)
	_ = json.Unmarshal(raw, &payload)
	cursor := payload.Variables.After
	first := payload.Variables.First

	// Announce arrival before the artificial delay so callers can cancel while
	// a request is still in flight.
	select {
	case m.arrived <- arrivalEvent{QueryID: qid, Cursor: cursor}:
	default:
	}

	m.mu.Lock()
	latency := m.latency
	m.mu.Unlock()
	if latency > 0 {
		select {
		case <-time.After(latency):
		case <-r.Context().Done():
			return
		}
	}

	offset := cursorOffset(cursor)
	if offset < 0 {
		m.record(qid, cursor, first, http.StatusBadRequest)
		http.Error(w, "invalid cursor", http.StatusBadRequest)
		return
	}

	m.mu.Lock()
	should429 := false
	if scripts := m.rateScripts[qid]; scripts != nil && scripts[cursor] > 0 {
		scripts[cursor]--
		should429 = true
	}
	items := m.streams[qid]
	m.mu.Unlock()

	if should429 {
		m.record(qid, cursor, first, http.StatusTooManyRequests)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"errors": []map[string]string{{"message": "rate limit exceeded (mock upstream)"}},
		})
		return
	}

	if items == nil {
		m.record(qid, cursor, first, http.StatusNotFound)
		http.Error(w, fmt.Sprintf("unknown mock stream %q", qid), http.StatusNotFound)
		return
	}

	pageSize := first
	if pageSize <= 0 {
		pageSize = 50
	}
	end := offset + pageSize
	if end > len(items) {
		end = len(items)
	}
	nodes := make([]map[string]string, 0, end-offset)
	for _, id := range items[offset:end] {
		nodes = append(nodes, map[string]string{"id": id})
	}
	hasNext := end < len(items)
	endCursor := ""
	if hasNext {
		endCursor = fmt.Sprintf("cur-%d", end)
	}

	m.record(qid, cursor, first, http.StatusOK)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"data": map[string]any{
			"issues": map[string]any{
				"nodes":    nodes,
				"pageInfo": map[string]any{"hasNextPage": hasNext, "endCursor": endCursor},
			},
		},
	})
}

// ---------------------------------------------------------------------------
// Shared test drivers
// ---------------------------------------------------------------------------

// fastRetryConfig is the deterministic, low-latency retry policy used by most
// tests; it keeps the production bounds (3 retries, 2s budget) while making
// repeated -count=5 runs quick.
func fastRetryConfig() RetryConfig {
	cfg := DefaultRetryConfig()
	cfg.BaseDelay = 10 * time.Millisecond
	cfg.MaxDelay = 30 * time.Millisecond
	return cfg
}

func testClient(tb testing.TB, srv *mockLinearServer, pageSize int, cfg RetryConfig, qid bool) *linearClient {
	tb.Helper()
	var underlying http.RoundTripper = http.DefaultTransport
	if qid {
		underlying = &queryIDTransport{Base: http.DefaultTransport}
	}
	return newLinearClientConfigured(srv.URL(), "lin_api_test-token", int64(pageSize), cfg, underlying)
}

func derefString(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func canonicalIDs(n int, pattern string) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fmt.Sprintf(pattern, i)
	}
	return out
}

// issuePageFetcher builds the ConnectionPage[string] fetcher that calls the
// real generated gql.ListIssues through the production client and maps the
// GraphQL connection to ordered id strings.
func issuePageFetcher(conn *linearClient, pageSize int) func(ctx context.Context, cursor string) (ConnectionPage[string], error) {
	return func(ctx context.Context, cursor string) (ConnectionPage[string], error) {
		resp, err := gql.ListIssues(ctx, conn.client, pageSize, cursor, true, &gql.IssueFilter{})
		if err != nil {
			return ConnectionPage[string]{}, err
		}
		if resp == nil || resp.Issues == nil || resp.Issues.PageInfo == nil {
			return ConnectionPage[string]{}, fmt.Errorf("missing issues.pageInfo in mock response")
		}
		page := ConnectionPage[string]{
			HasNext:   resp.Issues.PageInfo.HasNextPage != nil && *resp.Issues.PageInfo.HasNextPage,
			EndCursor: derefString(resp.Issues.PageInfo.EndCursor),
		}
		for _, node := range resp.Issues.Nodes {
			if node != nil && node.Id != nil {
				page.Nodes = append(page.Nodes, *node.Id)
			}
		}
		return page, nil
	}
}

// runIssueIDStream drives the real generated GraphQL call through the
// production retry-aware client and the generic pager, collecting node ids in
// stable order. maxRows > 0 enables the pager row budget.
func runIssueIDStream(ctx context.Context, conn *linearClient, pageSize, maxRows int) ([]string, Result, error) {
	var ids []string
	emit := func(_ context.Context, id string) error {
		ids = append(ids, id)
		return nil
	}
	result, err := PaginateConnection(ctx, PagerConfig{MaxRows: maxRows}, issuePageFetcher(conn, pageSize), emit)
	return ids, result, err
}

// assertGoroutinesSettled polls runtime.NumGoroutine until it returns close to
// baseline, guarding against hung goroutines left by termination paths.
func assertGoroutinesSettled(t *testing.T, baseline int) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= baseline+8 {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Errorf("goroutine count did not settle: baseline=%d current=%d", baseline, runtime.NumGoroutine())
}

// p95Duration returns the p95 (nearest-rank) of a duration sample.
func p95Duration(samples []time.Duration) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := int(float64(len(sorted))*0.95 + 0.999999) // ceil(0.95*n)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}
