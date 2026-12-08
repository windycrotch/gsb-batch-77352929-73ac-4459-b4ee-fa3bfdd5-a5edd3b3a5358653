package linode

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/anywhere"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

// mockLinodeAPI serves paginated Linode list endpoints. Each request is counted
// so tests can assert that no further pages are requested after cancellation.
type mockLinodeAPI struct {
	mu       sync.Mutex
	server   *httptest.Server
	pages    int
	pageSize int
	// failPage, when non-zero, returns failures for every request to that page
	// until failCount attempts have been made.
	failPage  int
	failCount int

	requests atomic.Int64
	pageReqs map[int]int
	reqTimes []time.Time
}

// requestTimes returns the arrival time of every request served so far.
func (m *mockLinodeAPI) requestTimes() []time.Time {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]time.Time(nil), m.reqTimes...)
}

// requestsAfter reports how many requests arrived at least d after cancelAt.
func (m *mockLinodeAPI) requestsAfter(cancelAt time.Time, d time.Duration) int {
	cutoff := cancelAt.Add(d)
	n := 0
	for _, at := range m.requestTimes() {
		if at.After(cutoff) {
			n++
		}
	}
	return n
}

func newMockLinodeAPI(t *testing.T, pages, pageSize int) *mockLinodeAPI {
	t.Helper()
	m := &mockLinodeAPI{pages: pages, pageSize: pageSize, pageReqs: map[int]int{}}
	m.server = httptest.NewServer(http.HandlerFunc(m.handle))
	t.Cleanup(m.server.Close)
	t.Setenv("LINODE_URL", m.server.URL)
	t.Setenv("LINODE_TOKEN", "test-token")
	return m
}

func (m *mockLinodeAPI) handle(w http.ResponseWriter, r *http.Request) {
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	if page <= 0 {
		page = 1
	}
	m.requests.Add(1)
	m.mu.Lock()
	m.reqTimes = append(m.reqTimes, time.Now())
	m.pageReqs[page]++
	fail := false
	if m.failPage == page && m.failCount > 0 {
		m.failCount--
		fail = true
	}
	pages, pageSize := m.pages, m.pageSize
	m.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	if fail {
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"errors":[{"reason":"Too many requests"}]}`))
		return
	}

	start := (page - 1) * pageSize
	data := make([]map[string]any, 0, max(pageSize, 0))
	for i := start; i < start+pageSize; i++ {
		data = append(data, map[string]any{
			"id":     i,
			"label":  fmt.Sprintf("instance-%d", i),
			"region": "us-east",
			"status": "running",
		})
	}
	_ = json.NewEncoder(w).Encode(map[string]any{
		"page":    page,
		"pages":   pages,
		"results": pages * pageSize,
		"data":    data,
	})
}

func (m *mockLinodeAPI) requestCount() int64 { return m.requests.Load() }

func testPluginServer(t *testing.T) (*plugin.Plugin, *grpc.PluginServer, string) {
	t.Helper()
	const connectionName = "linode_test"

	p := Plugin(context.Background())
	server := plugin.Server(&plugin.ServeOpts{PluginFunc: func(context.Context) *plugin.Plugin { return p }})
	if _, err := server.SetCacheOptions(&proto.SetCacheOptionsRequest{Enabled: false, MaxSizeMb: 64}); err != nil {
		t.Fatalf("SetCacheOptions: %v", err)
	}
	cfg := &proto.ConnectionConfig{
		Connection:      connectionName,
		Plugin:          "steampipe-plugin-linode",
		PluginShortName: "linode",
		PluginInstance:  "steampipe-plugin-linode",
	}
	if _, err := server.SetAllConnectionConfigs(&proto.SetAllConnectionConfigsRequest{
		Configs: []*proto.ConnectionConfig{cfg}, MaxCacheSizeMb: 64,
	}); err != nil {
		t.Fatalf("SetAllConnectionConfigs: %v", err)
	}
	return p, server, connectionName
}

// executeTable runs one query and returns the row count. It fails the test on
// a plugin-level error unless allowError is set.
func executeTable(t *testing.T, server *grpc.PluginServer, connection, table string, ctx context.Context, allowError bool) (int, error) {
	return executeTableWithLimit(t, server, connection, table, ctx, -1, allowError)
}

func executeTableWithLimit(t *testing.T, server *grpc.PluginServer, connection, table string, ctx context.Context, limit int64, allowError bool) (int, error) {
	t.Helper()
	stream := anywhere.NewLocalPluginStream(ctx)
	var limitPtr *proto.NullableInt
	if limit >= 0 {
		limitPtr = &proto.NullableInt{Value: limit}
	}
	req := &proto.ExecuteRequest{
		Table:        table,
		QueryContext: proto.NewQueryContext([]string{"id", "label"}, nil, limit, nil),
		CallId:       fmt.Sprintf("call-%s-%d", table, time.Now().UnixNano()),
		Connection:   connection,
		ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{
			connection: {Limit: limitPtr, CacheEnabled: false},
		},
		CacheEnabled: false,
	}
	server.CallExecuteAsync(req, stream)

	rows := 0
	var err error
	for {
		item, recvErr := stream.Recv()
		if recvErr != nil {
			err = recvErr
			break
		}
		if item == nil {
			break
		}
		if item.Row != nil {
			rows++
		}
	}
	if err != nil && !allowError {
		t.Fatalf("execute %s failed after %d rows: %v", table, rows, err)
	}
	return rows, err
}

func TestPaginationFetchesEveryPage(t *testing.T) {
	mock := newMockLinodeAPI(t, 5, 100)
	_, server, connection := testPluginServer(t)

	rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 500 {
		t.Fatalf("expected 500 rows across 5 pages, got %d", rows)
	}
	if got := mock.requestCount(); got != 5 {
		t.Fatalf("expected one request per page (5), got %d", got)
	}
}

func TestPaginationFirewallAndKubernetes(t *testing.T) {
	for _, tc := range []struct {
		table string
		path  string
	}{
		{"linode_firewall", "networking/firewalls"},
		{"linode_kubernetes_cluster", "lke/clusters"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			mock := newMockLinodeAPI(t, 5, 100)
			_, server, connection := testPluginServer(t)
			rows, err := executeTable(t, server, connection, tc.table, context.Background(), false)
			if err != nil {
				t.Fatalf("%s: %v", tc.table, err)
			}
			if rows != 500 {
				t.Fatalf("%s: expected 500 rows, got %d", tc.table, rows)
			}
			if got := mock.requestCount(); got != 5 {
				t.Fatalf("%s: expected 5 requests, got %d", tc.table, got)
			}
		})
	}
}

func TestPaginationEmptyAccount(t *testing.T) {
	mock := &mockLinodeAPI{pages: 0, pageSize: 0, pageReqs: map[int]int{}}
	mock.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"page": 1, "pages": 1, "results": 0, "data": []any{}})
	}))
	t.Cleanup(mock.server.Close)
	t.Setenv("LINODE_URL", mock.server.URL)
	t.Setenv("LINODE_TOKEN", "test-token")

	_, server, connection := testPluginServer(t)
	rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), false)
	if err != nil {
		t.Fatalf("empty account should not error: %v", err)
	}
	if rows != 0 {
		t.Fatalf("expected 0 rows, got %d", rows)
	}
}

func TestPaginationRetriesOn429(t *testing.T) {
	mock := newMockLinodeAPI(t, 5, 100)
	mock.failPage = 3
	mock.failCount = 2 // two 429s on page 3, then succeed

	_, server, connection := testPluginServer(t)
	rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), false)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 500 {
		t.Fatalf("expected 500 rows after retries, got %d", rows)
	}
	// 5 pages + 2 retries
	if got := mock.requestCount(); got != 7 {
		t.Fatalf("expected 7 requests, got %d", got)
	}
}

func TestPaginationFailsClearAfterRetriesExhausted(t *testing.T) {
	mock := newMockLinodeAPI(t, 5, 100)
	mock.failPage = 3
	mock.failCount = 10 // more 429s than the retry budget

	_, server, connection := testPluginServer(t)
	rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), true)
	if err == nil {
		t.Fatalf("expected an error after exhausting retries, got %d rows", rows)
	}
	// The query must fail loudly instead of silently returning a partial page
	// set: page 3 was requested 1 + 3 retries = 4 times.
	mock.mu.Lock()
	page3 := mock.pageReqs[3]
	mock.mu.Unlock()
	if page3 != 4 {
		t.Fatalf("expected 4 attempts on page 3 (1 + 3 retries), got %d", page3)
	}
	if rows != 200 {
		t.Fatalf("expected rows only from pages 1-2 before failure, got %d", rows)
	}
}

func TestPaginationCancellationStopsRequests(t *testing.T) {
	mock := newMockLinodeAPI(t, 50, 100)
	_, server, connection := testPluginServer(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	rows := 0
	go func() {
		defer close(done)
		stream := anywhere.NewLocalPluginStream(ctx)
		req := &proto.ExecuteRequest{
			Table:                 "linode_instance",
			QueryContext:          proto.NewQueryContext([]string{"id"}, nil, -1, nil),
			CallId:                "cancel-call",
			Connection:            connection,
			ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{connection: {CacheEnabled: false}},
		}
		server.CallExecuteAsync(req, stream)
		for {
			item, err := stream.Recv()
			if err != nil || item == nil {
				return
			}
			if item.Row != nil {
				rows++
			}
		}
	}()

	// Let a couple of pages go by, then cancel.
	for mock.requestCount() < 3 {
		time.Sleep(time.Millisecond)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("query did not stop after cancellation")
	}

	// The scan has returned; observation is deferred by the SDK's last row
	// flush, so require convergence first and then a full idle window.
	time.Sleep(250 * time.Millisecond)
	settled := mock.requestCount()
	time.Sleep(200 * time.Millisecond)
	if after := mock.requestCount(); after != settled {
		t.Fatalf("requests continued after cancellation: %d -> %d", settled, after)
	}
	if rows == 0 {
		t.Fatal("expected rows to have streamed before cancellation")
	}

	// A fresh query on the same connection must start cleanly and fetch all
	// 5 pages (no residual backoff state).
	mock.mu.Lock()
	mock.pages = 5
	mock.mu.Unlock()
	freshRows, err := executeTable(t, server, connection, "linode_instance", context.Background(), false)
	if err != nil {
		t.Fatalf("restart after cancellation failed: %v", err)
	}
	if freshRows != 500 {
		t.Fatalf("restart expected 500 rows, got %d", freshRows)
	}
}

func TestPaginationConcurrentQueries(t *testing.T) {
	_ = newMockLinodeAPI(t, 5, 100)
	_, server, connection := testPluginServer(t)

	const queries = 8
	var wg sync.WaitGroup
	durations := make([]time.Duration, queries)
	start := time.Now()
	for i := 0; i < queries; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			qStart := time.Now()
			rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), true)
			durations[i] = time.Since(qStart)
			if err != nil {
				t.Errorf("query %d failed: %v", i, err)
			}
			if rows != 500 {
				t.Errorf("query %d got %d rows, want 500", i, rows)
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if elapsed > 3*time.Second {
		t.Fatalf("8 concurrent queries took %s, want <= 3s", elapsed)
	}
	t.Logf("8 concurrent paginated queries finished in %s", elapsed)
}

func TestPaginationRespectsRowLimit(t *testing.T) {
	mock := newMockLinodeAPI(t, 5, 100)
	_, server, connection := testPluginServer(t)

	rows, err := executeTableWithLimit(t, server, connection, "linode_instance", context.Background(), 150, false)
	if err != nil {
		t.Fatal(err)
	}
	if rows != 150 {
		t.Fatalf("expected 150 rows for a 150-row limit, got %d", rows)
	}
	// 150 rows requires pages 1 and 2; page 3 must never be requested.
	mock.mu.Lock()
	page3 := mock.pageReqs[3]
	mock.mu.Unlock()
	if page3 != 0 {
		t.Fatalf("page 3 requested %d times despite the row limit being met on page 2", page3)
	}
}

func TestPaginationRequestBudget(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failPage  int
		failCount int
		wantReqs  int
	}{
		{name: "clean", wantReqs: 5},
		{name: "one-retry", failPage: 2, failCount: 1, wantReqs: 6},
		{name: "full-retry-budget", failPage: 2, failCount: 3, wantReqs: 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockLinodeAPI(t, 5, 100)
			mock.failPage, mock.failCount = tc.failPage, tc.failCount
			_, server, connection := testPluginServer(t)
			rows, err := executeTable(t, server, connection, "linode_instance", context.Background(), false)
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			if rows != 500 {
				t.Fatalf("%s: expected 500 rows, got %d", tc.name, rows)
			}
			if got := mock.requestCount(); got != int64(tc.wantReqs) {
				t.Fatalf("%s: expected %d requests (pages + retries <= pages+3), got %d",
					tc.name, tc.wantReqs, got)
			}
		})
	}
}

// The Steampipe query cache is enabled by default in production, and in that
// mode the SDK hands the list call a context it does not cancel directly:
// cancellation travels through the cache's no-subscriber path and is
// asynchronous. Verify the convergence bound that matters - no page request
// starts more than 200ms after the user cancels - and that requests do stop.
func TestPaginationCancellationWithCacheEnabled(t *testing.T) {
	mock := newMockLinodeAPI(t, 50, 100)
	_, server, connection := testPluginServer(t)
	if _, err := server.SetCacheOptions(&proto.SetCacheOptionsRequest{Enabled: true, MaxSizeMb: 64}); err != nil {
		t.Fatalf("SetCacheOptions: %v", err)
	}

	cancelAt := time.Now()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		stream := anywhere.NewLocalPluginStream(ctx)
		req := &proto.ExecuteRequest{
			Table:                 "linode_instance",
			QueryContext:          proto.NewQueryContext([]string{"id"}, nil, -1, nil),
			CallId:                "cancel-cache-call",
			Connection:            connection,
			ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{connection: {CacheEnabled: true}},
			CacheEnabled:          true,
		}
		server.CallExecuteAsync(req, stream)
		for {
			item, err := stream.Recv()
			if err != nil || item == nil {
				return
			}
		}
	}()

	for mock.requestCount() < 3 {
		time.Sleep(time.Millisecond)
	}
	cancelAt = time.Now()
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("cached query did not stop after cancellation")
	}

	if n := mock.requestsAfter(cancelAt, 200*time.Millisecond); n > 0 {
		t.Fatalf("%d page requests started more than 200ms after cancellation", n)
	}

	// Quiescence: allow the cancellation to converge (the 200ms bound is
	// asserted above), then require a full idle window - the counter is
	// observed over a span, not as a single snapshot, so a straggler handler
	// that lands just as we look cannot produce a false pass.
	if wait := 250*time.Millisecond - time.Since(cancelAt); wait > 0 {
		time.Sleep(wait)
	}
	settled := mock.requestCount()
	time.Sleep(300 * time.Millisecond)
	if after := mock.requestCount(); after != settled {
		rel := make([]time.Duration, 0, len(mock.requestTimes()))
		for _, at := range mock.requestTimes() {
			rel = append(rel, at.Sub(cancelAt).Round(time.Millisecond))
		}
		t.Fatalf("requests still arriving after cancellation: %d -> %d, offsets %v", settled, after, rel)
	}
}
