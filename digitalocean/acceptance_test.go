//go:build acceptance

package digitalocean

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/turbot/steampipe-plugin-sdk/v6/anywhere"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc"
	"github.com/turbot/steampipe-plugin-sdk/v6/grpc/proto"
	"github.com/turbot/steampipe-plugin-sdk/v6/plugin"
)

const (
	acceptanceConnection = "digitalocean_acceptance"
	// performance budgets from the task definition
	completeListP95Budget = 3 * time.Second
	rateLimitP95Budget    = 6 * time.Second
	memoryDeltaBudget     = 64 * 1024 * 1024 // 64 MB
	cancelSettleWindow    = 200 * time.Millisecond
)

// tableSpec describes one of the four paginated tables driven end to end.
type tableSpec struct {
	table      string
	path       string
	idColumn   string
	idIsString bool
	nameColumn string
	mockItems  int
	mockPages  int
}

func paginatedTableSpecs() []tableSpec {
	return []tableSpec{
		{table: "digitalocean_droplet", path: "/v2/droplets", idColumn: "id", nameColumn: "name"},
		{table: "digitalocean_database", path: "/v2/databases", idColumn: "id", nameColumn: "name", idIsString: true},
		{table: "digitalocean_kubernetes_cluster", path: "/v2/kubernetes/clusters", idColumn: "id", nameColumn: "name", idIsString: true},
		{table: "digitalocean_load_balancer", path: "/v2/load_balancers", idColumn: "id", nameColumn: "name", idIsString: true},
	}
}

// acceptanceServer builds the real plugin server and registers a connection
// whose token is a dummy value; the upstream URL is redirected to the mock.
func acceptanceServer(t *testing.T, endpoint string) *grpc.PluginServer {
	t.Helper()
	server := plugin.Server(&plugin.ServeOpts{PluginFunc: Plugin})
	if _, err := server.SetCacheOptions(&proto.SetCacheOptionsRequest{Enabled: false, MaxSizeMb: 32}); err != nil {
		t.Fatalf("SetCacheOptions: %v", err)
	}
	cfg := &proto.ConnectionConfig{
		Connection:      acceptanceConnection,
		Plugin:          "steampipe-plugin-digitalocean-test",
		PluginShortName: "digitalocean",
		PluginInstance:  "steampipe-plugin-digitalocean-test",
		Config:          fmt.Sprintf("token = %q", "acceptance-test-token"),
	}
	if _, err := server.SetAllConnectionConfigs(&proto.SetAllConnectionConfigsRequest{
		Configs: []*proto.ConnectionConfig{cfg}, MaxCacheSizeMb: 32,
	}); err != nil {
		t.Fatalf("SetAllConnectionConfigs: %v", err)
	}
	t.Setenv("DIGITALOCEAN_API_URL", endpoint)
	return server
}

// queryResult is what one end-to-end list query produced.
type queryResult struct {
	ids       []string
	durations time.Duration
	err       error
}

// runQuery executes one list query end to end through the plugin server and
// drains every streamed row. cancelAfter > 0 cancels the stream context once
// that many rows have been received.
func runQuery(t *testing.T, server *grpc.PluginServer, spec tableSpec, limit int64, cancelAfter int, cancelFuncHolder **context.CancelFunc) queryResult {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	if cancelFuncHolder != nil {
		*cancelFuncHolder = &cancel
	}
	defer cancel()

	stream := anywhere.NewLocalPluginStream(ctx)
	qc := proto.NewQueryContext([]string{spec.idColumn, spec.nameColumn}, nil, -1, nil)
	ecd := &proto.ExecuteConnectionData{CacheEnabled: false}
	if limit >= 0 {
		ecd.Limit = &proto.NullableInt{Value: limit}
	}
	req := &proto.ExecuteRequest{
		Table:                 spec.table,
		QueryContext:          qc,
		CallId:                grpc.BuildCallId(),
		Connection:            acceptanceConnection,
		ExecuteConnectionData: map[string]*proto.ExecuteConnectionData{acceptanceConnection: ecd},
		CacheEnabled:          false,
	}

	start := time.Now()
	server.CallExecuteAsync(req, stream)

	var ids []string
	cancelledByUs := cancelAfter > 0
	for {
		resp, err := stream.Recv()
		if err != nil {
			// When the harness cancels the stream context, the SDK surfaces the
			// context error from Recv. That is the cancellation itself, not a
			// query failure: Steampipe treats it as a clean end of scan.
			if cancelledByUs && errors.Is(err, context.Canceled) {
				return queryResult{ids: ids, durations: time.Since(start)}
			}
			return queryResult{ids: ids, durations: time.Since(start), err: err}
		}
		if resp == nil {
			return queryResult{ids: ids, durations: time.Since(start)}
		}
		if resp.Row == nil {
			continue
		}
		id := resp.Row.Columns[spec.idColumn]
		if id == nil {
			continue
		}
		if spec.idIsString {
			ids = append(ids, id.GetStringValue())
		} else {
			ids = append(ids, fmt.Sprint(id.GetIntValue()))
		}
		if cancelAfter > 0 && len(ids) >= cancelAfter {
			cancel()
			cancelAfter = 0
		}
	}
}

func expectedItems(spec tableSpec) int {
	return spec.mockPages * spec.mockItems
}

func assertCompleteAndUnique(t *testing.T, spec tableSpec, ids []string) {
	t.Helper()
	if err := checkCompleteAndUnique(spec, ids); err != nil {
		t.Fatal(err)
	}
}

// checkCompleteAndUnique is the goroutine-safe form of the completeness check:
// it returns an error instead of calling t.FailNow, which is not allowed from a
// goroutine other than the test goroutine.
func checkCompleteAndUnique(spec tableSpec, ids []string) error {
	if want := expectedItems(spec); len(ids) != want {
		return fmt.Errorf("%s: streamed %d rows, want %d", spec.table, len(ids), want)
	}
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if _, duplicate := seen[id]; duplicate {
			return fmt.Errorf("%s: duplicate row id %q", spec.table, id)
		}
		seen[id] = struct{}{}
	}
	return nil
}

func TestAcceptanceCompleteListP95(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)

	const rounds = 10
	for _, spec := range paginatedTableSpecs() {
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages
		var durations []time.Duration
		for i := 0; i < rounds+1; i++ { // one warm-up round, discarded
			result := runQuery(t, pluginServer, spec, -1, 0, nil)
			if result.err != nil {
				t.Fatalf("%s round %d: %v", spec.table, i, result.err)
			}
			assertCompleteAndUnique(t, spec, result.ids)
			if i > 0 {
				durations = append(durations, result.durations)
			}
		}
		p95 := percentile(durations, 95)
		t.Logf("%s: rounds=%v p95=%v", spec.table, durations, p95)
		if p95 > completeListP95Budget {
			t.Fatalf("%s: p95 %v exceeds budget %v", spec.table, p95, completeListP95Budget)
		}
	}
}

func TestAcceptanceRateLimitRetriesP95(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	// Three different pages are rate limited twice before succeeding.
	upstream.rateLimitOnPage = map[int]int{5: 2, 20: 2, 35: 2}
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)
	spec := paginatedTableSpecs()[0] // droplets
	spec.mockItems = upstream.itemsPerPage
	spec.mockPages = upstream.totalPages

	const rounds = 10
	var durations []time.Duration
	for i := 0; i < rounds+1; i++ { // one warm-up round, discarded
		result := runQuery(t, pluginServer, spec, -1, 0, nil)
		if result.err != nil {
			t.Fatalf("round %d: rate limited query should recover, got %v", i, result.err)
		}
		assertCompleteAndUnique(t, spec, result.ids)
		if i > 0 {
			durations = append(durations, result.durations)
		}
	}
	p95 := percentile(durations, 95)
	t.Logf("rate limit: rounds=%v p95=%v", durations, p95)
	if p95 > rateLimitP95Budget {
		t.Fatalf("rate limited p95 %v exceeds budget %v", p95, rateLimitP95Budget)
	}
}

func TestAcceptanceRetriesExhaustedReturnsError(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	upstream.alwaysFailOnPage = map[int]int{10: 503}
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)
	spec := paginatedTableSpecs()[0]
	spec.mockItems = upstream.itemsPerPage
	spec.mockPages = upstream.totalPages

	result := runQuery(t, pluginServer, spec, -1, 0, nil)
	if result.err == nil {
		t.Fatalf("a permanently failing page must surface an explicit error, got nil")
	}
	t.Logf("explicit error: %v", result.err)
	// Attempts to the failing page: 1 + maxPageRetries.
	if got := upstream.requestCount(spec.path); got != 9+maxPageRetries+1 {
		t.Fatalf("upstream requests = %d, want %d (9 good pages + %d attempts on page 10)",
			got, 9+maxPageRetries+1, maxPageRetries+1)
	}
	// Rows streamed before the failing page may be present, but the query must
	// have failed rather than reported a complete result.
	if len(result.ids) != 9*spec.mockItems {
		t.Fatalf("streamed %d rows before failure, want %d", len(result.ids), 9*spec.mockItems)
	}
}

func TestAcceptanceCancellationStopsUpstream(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	upstream.totalPages = 200
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)
	spec := paginatedTableSpecs()[0]
	spec.mockItems = upstream.itemsPerPage
	spec.mockPages = upstream.totalPages

	var cancelFn *context.CancelFunc
	result := runQuery(t, pluginServer, spec, -1, 25, &cancelFn)
	if cancelFn == nil {
		t.Fatalf("cancel func was not captured")
	}
	// Cancellation must not be reported as an error.
	if result.err != nil {
		t.Fatalf("cancelled query returned error: %v", result.err)
	}
	cancelObserved := time.Now()

	// No upstream request may be issued more than 200ms after cancellation.
	time.Sleep(cancelSettleWindow)
	if r, found := upstream.lastRequestAfter(cancelObserved.Add(cancelSettleWindow)); found {
		t.Fatalf("upstream request issued %v after cancellation (page %d)", time.Since(r.At), r.Page)
	}
	countAfterWindow := upstream.requestCount(spec.path)
	time.Sleep(150 * time.Millisecond)
	if got := upstream.requestCount(spec.path); got != countAfterWindow {
		t.Fatalf("upstream requests kept growing after cancellation: %d -> %d", countAfterWindow, got)
	}
	// It must not have walked all 200 pages.
	if countAfterWindow > 40 {
		t.Fatalf("cancelled query still fetched %d pages", countAfterWindow)
	}
}

func TestAcceptanceCancellationDoesNotAffectOtherQueries(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	upstream.totalPages = 50
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)

	// One query is cancelled after 10 rows; the other seven must all complete
	// with full, unique results.
	var wg sync.WaitGroup
	results := make([]queryResult, 8)
	specs := paginatedTableSpecs()
	for i := 0; i < 8; i++ {
		spec := specs[i%len(specs)]
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages
		cancelAfter := 0
		if i == 0 {
			cancelAfter = 10
		}
		wg.Add(1)
		go func(i int, spec tableSpec) {
			defer wg.Done()
			results[i] = runQuery(t, pluginServer, spec, -1, cancelAfter, nil)
		}(i, spec)
	}
	wg.Wait()

	for i := 1; i < 8; i++ {
		spec := specs[i%len(specs)]
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages
		if results[i].err != nil {
			t.Fatalf("query %d (%s) failed: %v", i, spec.table, results[i].err)
		}
		assertCompleteAndUnique(t, spec, results[i].ids)
	}
	if results[0].err != nil {
		t.Fatalf("cancelled query returned error: %v", results[0].err)
	}
}

func TestAcceptanceConcurrentMemoryDelta(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 20 * time.Millisecond
	upstream.totalPages = 50
	server := upstream.start()
	defer shutdownMock(server)

	pluginServer := acceptanceServer(t, server.URL)
	specs := paginatedTableSpecs()

	// Warm up the plugin (table initialisation, connection cache, HTTP pool)
	// so the baseline does not include one-time allocations.
	warm := specs[0]
	warm.mockItems = upstream.itemsPerPage
	warm.mockPages = upstream.totalPages
	runQuery(t, pluginServer, warm, -1, 0, nil)
	debug.FreeOSMemory()
	time.Sleep(50 * time.Millisecond)
	baseline, err := processResidentBytes()
	if err != nil {
		t.Skipf("cannot read process memory: %v", err)
	}
	t.Logf("baseline resident memory: %.1f MB", float64(baseline)/1024/1024)

	var peak atomic.Uint64
	peak.Store(baseline)
	stopSampling := make(chan struct{})
	var samplerWg sync.WaitGroup
	samplerWg.Add(1)
	go func() {
		defer samplerWg.Done()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopSampling:
				return
			case <-ticker.C:
				if cur, err := processResidentBytes(); err == nil {
					if cur > peak.Load() {
						peak.Store(cur)
					}
				}
			}
		}
	}()

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		spec := specs[i%len(specs)]
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages
		wg.Add(1)
		go func(spec tableSpec) {
			defer wg.Done()
			result := runQuery(t, pluginServer, spec, -1, 0, nil)
			if result.err != nil {
				t.Errorf("%s: %v", spec.table, result.err)
				return
			}
			if err := checkCompleteAndUnique(spec, result.ids); err != nil {
				t.Error(err)
			}
		}(spec)
	}
	wg.Wait()
	close(stopSampling)
	samplerWg.Wait()

	delta := int64(peak.Load()) - int64(baseline)
	t.Logf("peak resident memory: %.1f MB, delta %.1f MB", float64(peak.Load())/1024/1024, float64(delta)/1024/1024)
	if delta > memoryDeltaBudget {
		t.Fatalf("resident memory grew by %.1f MB, budget is %.0f MB", float64(delta)/1024/1024, float64(memoryDeltaBudget)/1024/1024)
	}
}

func TestAcceptanceEdgePagesTerminate(t *testing.T) {
	t.Run("empty page ends the walk", func(t *testing.T) {
		upstream := newMockUpstream()
		upstream.delay = 5 * time.Millisecond
		upstream.emptyPageAt = 8
		server := upstream.start()
		defer shutdownMock(server)
		pluginServer := acceptanceServer(t, server.URL)
		spec := paginatedTableSpecs()[0]
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages

		result := runQuery(t, pluginServer, spec, -1, 0, nil)
		if result.err != nil {
			t.Fatalf("empty page should end cleanly, got %v", result.err)
		}
		if want := 7 * upstream.itemsPerPage; len(result.ids) != want {
			t.Fatalf("streamed %d rows, want %d", len(result.ids), want)
		}
		if got := upstream.requestCount(spec.path); got != 8 {
			t.Fatalf("fetched %d pages, want 8 (stop at the empty page)", got)
		}
	})

	t.Run("missing next marker ends the walk", func(t *testing.T) {
		upstream := newMockUpstream()
		upstream.delay = 5 * time.Millisecond
		upstream.omitNextAt = 4
		server := upstream.start()
		defer shutdownMock(server)
		pluginServer := acceptanceServer(t, server.URL)
		spec := paginatedTableSpecs()[0]
		spec.mockItems = upstream.itemsPerPage
		spec.mockPages = upstream.totalPages

		result := runQuery(t, pluginServer, spec, -1, 0, nil)
		if result.err != nil {
			t.Fatalf("missing next marker should end cleanly, got %v", result.err)
		}
		if want := 4 * upstream.itemsPerPage; len(result.ids) != want {
			t.Fatalf("streamed %d rows, want %d", len(result.ids), want)
		}
		if got := upstream.requestCount(spec.path); got != 4 {
			t.Fatalf("fetched %d pages, want 4", got)
		}
	})
}

func TestAcceptanceLimitStopsPaging(t *testing.T) {
	upstream := newMockUpstream()
	upstream.delay = 5 * time.Millisecond
	server := upstream.start()
	defer shutdownMock(server)
	pluginServer := acceptanceServer(t, server.URL)
	spec := paginatedTableSpecs()[0]
	spec.mockItems = upstream.itemsPerPage
	spec.mockPages = upstream.totalPages

	result := runQuery(t, pluginServer, spec, 30, 0, nil)
	if result.err != nil {
		t.Fatalf("limit query failed: %v", result.err)
	}
	if len(result.ids) != 30 {
		t.Fatalf("streamed %d rows for LIMIT 30", len(result.ids))
	}
	// LIMIT 30 with 20 items per page needs 2 pages, never all 50.
	if got := upstream.requestCount(spec.path); got > 2 {
		t.Fatalf("LIMIT 30 fetched %d pages, want at most 2", got)
	}
}
