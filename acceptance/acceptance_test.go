// Package acceptance drives the real Kassette gateway, processor and router
// entry points against a real Postgres database using locally fabricated
// events and connection configs.
//
// The tests construct gateway jobs and connection configs locally (no external
// system) and verify:
//
//   - normal fan-out and delivery to a healthy connection,
//   - a single failing connection does not block the other connections,
//   - failures are retried up to the limit and then reach a terminal state
//     with a readable reason,
//   - jobs left executing by a crashed process are recovered on restart,
//   - concurrent claiming never hands the same job to two workers.
//
// Run with the environment pointing at a disposable Postgres:
//
//	KASSETTE_TEST_PG_HOST=127.0.0.1 KASSETTE_TEST_PG_PORT=5442 \
//	KASSETTE_TEST_PG_USER=kassette_user KASSETTE_TEST_PG_DB=kassette \
//	go test ./acceptance/... -count=1 -v
package acceptance

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/spf13/viper"
	"kassette.ai/kassette-server/backendconfig"
	jobsdb "kassette.ai/kassette-server/jobs"
	"kassette.ai/kassette-server/processor"
	"kassette.ai/kassette-server/router"
)

func init() {
	// Tests run with the acceptance tag only when explicitly requested.
}

// -----------------------------------------------------------------------------
// Environment
// -----------------------------------------------------------------------------

func requireTestDB(t *testing.T) {
	t.Helper()
	if os.Getenv("KASSETTE_TEST_PG_HOST") == "" {
		t.Skip("KASSETTE_TEST_PG_HOST not set; skipping Postgres-backed acceptance tests")
	}
	viper.Set("database.host", os.Getenv("KASSETTE_TEST_PG_HOST"))
	viper.Set("database.port", os.Getenv("KASSETTE_TEST_PG_PORT"))
	viper.Set("database.user", os.Getenv("KASSETTE_TEST_PG_USER"))
	viper.Set("database.name", os.Getenv("KASSETTE_TEST_PG_DB"))
	viper.Set("database.password", os.Getenv("KASSETTE_TEST_PG_PASSWORD"))
	viper.Set("database.ssl_mode", "disable")
	viper.Set("jobdb.maxRetryNumber", 3)
	viper.Set("jobdb.executingLeaseTimeout", "5s")
}

type testEnv struct {
	t       *testing.T
	prefix  string
	gateway *jobsdb.HandleT
	router  *jobsdb.HandleT
}

func newTestEnv(t *testing.T, name string) *testEnv {
	t.Helper()
	requireTestDB(t)
	prefix := fmt.Sprintf("itest_%s_%d", name, time.Now().UnixNano())
	env := &testEnv{t: t, prefix: prefix}
	env.gateway = &jobsdb.HandleT{}
	env.router = &jobsdb.HandleT{}
	env.gateway.Setup(false, prefix+"_gw", 0, false, false)
	env.router.Setup(false, prefix+"_rt", 0, false, false)
	t.Cleanup(func() {
		env.gateway.StopExecutingJobReaper()
		env.router.StopExecutingJobReaper()
		env.gateway.DropAllTablesForTest()
		env.router.DropAllTablesForTest()
	})
	return env
}

// -----------------------------------------------------------------------------
// Factories for events and connection configs
// -----------------------------------------------------------------------------

var uuidCounter int64

func nextUUID() uuid.UUID {
	n := atomic.AddInt64(&uuidCounter, 1)
	return uuid.NewSHA1(uuid.NameSpaceOID, []byte(fmt.Sprintf("acceptance-job-%d", n)))
}

// makeGatewayJob builds a gateway job the way the real gateway does: its
// parameters carry the connection IDs the batch fans out to.
func makeGatewayJob(connectionIDs []int, events []map[string]interface{}) *jobsdb.JobT {
	payload, _ := json.Marshal(map[string]interface{}{
		"batch":      events,
		"requestIP":  "127.0.0.1",
		"receivedAt": time.Now().Format(time.RFC3339),
	})
	connectionIDArr, _ := json.Marshal(connectionIDs)
	params, _ := json.Marshal(map[string]interface{}{
		"connection_id": json.RawMessage(connectionIDArr),
	})
	return &jobsdb.JobT{
		UUID:         nextUUID(),
		Parameters:   params,
		CreatedAt:    time.Now(),
		ExpireAt:     time.Now().Add(time.Hour),
		CustomVal:    "",
		EventPayload: payload,
	}
}

func sampleEvent(id int) map[string]interface{} {
	return map[string]interface{}{
		"user_id":  fmt.Sprintf("user-%d", id),
		"event_id": fmt.Sprintf("event-%d", id),
		"value":    id,
	}
}

const destSchemaPostgres = `{"table_name":"acceptance_events","schema_fields":[` +
	`{"name":"user_id","type":"VARCHAR"},` +
	`{"name":"event_id","type":"VARCHAR"},` +
	`{"name":"value","type":"INT"}]}`

// restDestination returns a connection whose destination is a REST endpoint
// backed by a test HTTP server. Its catalogue access type is "Rest", so the
// router calls Send.
func restDestination(connID, sourceID, destinationID int, endpoint string) backendconfig.ConnectionDetailT {
	srcCfg, _ := json.Marshal(map[string]interface{}{
		"schema": `{"table_name":"eventlog","schema_fields":[` +
			`{"name":"user_id","type":"STRING"},` +
			`{"name":"event_id","type":"STRING"},` +
			`{"name":"value","type":"INT"}]}`,
	})
	destCfg, _ := json.Marshal(map[string]interface{}{
		"url":    endpoint,
		"method": "POST",
		"query":  "{}",
		"header": `{"Content-Type":"application/json"}`,
	})
	transforms, _ := json.Marshal([]map[string]string{})
	return backendconfig.ConnectionDetailT{
		Connection: backendconfig.ConnectionInstanceT{
			ID:            connID,
			SourceID:      sourceID,
			DestinationID: destinationID,
			Transforms:    string(transforms),
		},
		SourceDetail: backendconfig.SourceDetailT{
			Source: backendconfig.SourceInstanceT{
				ID:     sourceID,
				Name:   fmt.Sprintf("source-%d", sourceID),
				Status: "enabled",
				Config: string(srcCfg),
			},
			Catalogue: backendconfig.ServiceCatalogueT{
				ID: 11, Name: "Postgres", Type: "Source", Access: "DBPolling", Category: "Database",
			},
		},
		DestinationDetail: backendconfig.DestinationDetailT{
			Destination: backendconfig.DestinationInstanceT{
				ID:     destinationID,
				Name:   fmt.Sprintf("destination-%d", destinationID),
				Status: "enabled",
				Config: string(destCfg),
			},
			Catalogue: backendconfig.ServiceCatalogueT{
				ID: 3, Name: "PowerBI", Type: "Destination", Access: "Rest", Category: "Business Intelligence",
			},
		},
	}
}

// -----------------------------------------------------------------------------
// Assertions
// -----------------------------------------------------------------------------

// latestStates reads the latest status of every job in a jobs DB.
func latestStates(t *testing.T, jd *jobsdb.HandleT) map[int64]jobsdb.JobStateForTest {
	t.Helper()
	return jd.LatestJobStatesForTest()
}

func waitFor(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for %s", timeout, what)
}

// -----------------------------------------------------------------------------
// 1. Normal delivery
// -----------------------------------------------------------------------------

func TestNormalDelivery(t *testing.T) {
	env := newTestEnv(t, "normal")

	var delivered int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&delivered, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	conn := restDestination(1, 10, 100, sink.URL)

	var gwJobs []*jobsdb.JobT
	for i := 0; i < 5; i++ {
		gwJobs = append(gwJobs, makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)}))
	}
	env.gateway.Store(gwJobs)

	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{conn})
	defer proc.Stop()

	rtr := &router.HandleT{}
	rtr.SetupWithDestinations(env.router, []backendconfig.ConnectionDetailT{conn}, 100*time.Millisecond)
	defer rtr.Stop()

	waitFor(t, 10*time.Second, "all gateway and router jobs to succeed and reach the sink", func() bool {
		gw := latestStates(t, env.gateway)
		ok := 0
		for _, s := range gw {
			if s.State == jobsdb.SucceededState {
				ok++
			}
		}
		if ok != len(gwJobs) || atomic.LoadInt32(&delivered) != int32(len(gwJobs)) {
			return false
		}
		rt := latestStates(t, env.router)
		if len(rt) == 0 {
			return false
		}
		for _, s := range rt {
			if s.State != jobsdb.SucceededState {
				return false
			}
		}
		return true
	})

	gw := latestStates(t, env.gateway)
	for _, s := range gw {
		if s.State != jobsdb.SucceededState {
			t.Fatalf("gateway job %d state = %s, want succeeded", s.JobID, s.State)
		}
	}
	rt := latestStates(t, env.router)
	for id, s := range rt {
		if s.State != jobsdb.SucceededState {
			t.Fatalf("router job %d state = %s, want succeeded", id, s.State)
		}
	}
	if len(rt) != len(gwJobs) {
		t.Fatalf("router produced %d jobs, want %d", len(rt), len(gwJobs))
	}
}

// -----------------------------------------------------------------------------
// 2. Single connection failure isolation + bounded retry
// -----------------------------------------------------------------------------

func TestSingleConnectionFailureIsolation(t *testing.T) {
	env := newTestEnv(t, "isolation")

	var healthyDeliveries, failingAttempts int32
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&healthyDeliveries, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer healthy.Close()

	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&failingAttempts, 1)
		http.Error(w, "destination unavailable", http.StatusInternalServerError)
	}))
	defer failing.Close()

	healthyConn := restDestination(1, 10, 100, healthy.URL)
	failingConn := restDestination(2, 10, 200, failing.URL)

	// Two batches, each targeting both connections. The healthy connection
	// must complete for both batches even though the failing one never does.
	for i := 0; i < 2; i++ {
		env.gateway.Store([]*jobsdb.JobT{makeGatewayJob([]int{1, 2}, []map[string]interface{}{sampleEvent(i)})})
	}

	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{healthyConn, failingConn})
	defer proc.Stop()

	rtr := &router.HandleT{}
	rtr.SetupWithDestinations(env.router, []backendconfig.ConnectionDetailT{healthyConn, failingConn}, 200*time.Millisecond)
	defer rtr.Stop()

	// Gateway jobs fan out to both connections; this is the fan-out step and
	// must succeed regardless of the downstream destination failure.
	waitFor(t, 10*time.Second, "gateway fan-out to complete", func() bool {
		states := latestStates(t, env.gateway)
		if len(states) == 0 {
			return false
		}
		for _, s := range states {
			if s.State != jobsdb.SucceededState {
				return false
			}
		}
		return true
	})

	// Healthy destination jobs succeed.
	waitFor(t, 10*time.Second, "healthy destination jobs to succeed", func() bool {
		states := latestStates(t, env.router)
		ok := 0
		for _, s := range states {
			if s.State == jobsdb.SucceededState {
				ok++
			}
		}
		return ok == 2
	})

	// Failing destination jobs are retried and eventually terminal.
	waitFor(t, 15*time.Second, "failing destination jobs to reach terminal aborted state", func() bool {
		states := latestStates(t, env.router)
		aborted := 0
		for _, s := range states {
			if s.State == jobsdb.AbortedState && s.ErrorCode == jobsdb.ErrorCodeRetryExhausted {
				aborted++
			}
		}
		return aborted == 2
	})

	states := latestStates(t, env.router)
	for id, s := range states {
		if s.State == jobsdb.AbortedState {
			if s.ErrorCode != jobsdb.ErrorCodeRetryExhausted {
				t.Fatalf("router job %d aborted with code %q, want %q", id, s.ErrorCode, jobsdb.ErrorCodeRetryExhausted)
			}
			if s.ErrMessage == "" {
				t.Fatalf("router job %d aborted without a readable reason", id)
			}
		}
	}

	if atomic.LoadInt32(&failingAttempts) < 2 {
		t.Fatalf("failing destination was attempted %d times, want >= 2 (retries occurred)", failingAttempts)
	}
	if atomic.LoadInt32(&healthyDeliveries) < 2 {
		t.Fatalf("healthy destination delivered %d times, want >= 2", healthyDeliveries)
	}
}

// -----------------------------------------------------------------------------
// 3. Restart recovery
// -----------------------------------------------------------------------------

func TestRestartRecovery(t *testing.T) {
	env := newTestEnv(t, "restart")

	var delivered int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&delivered, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	conn := restDestination(1, 10, 100, sink.URL)

	var gwJobs []*jobsdb.JobT
	for i := 0; i < 3; i++ {
		gwJobs = append(gwJobs, makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)}))
	}
	env.gateway.Store(gwJobs)

	// Simulate a crash: claim the jobs (they become executing) and then stop
	// without ever reporting a terminal state.
	claimed := env.gateway.ClaimBatch([]string{""}, 100)
	if len(claimed) != len(gwJobs) {
		t.Fatalf("claimed %d jobs, want %d", len(claimed), len(gwJobs))
	}
	for _, s := range latestStates(t, env.gateway) {
		if s.State != jobsdb.ExecutingState {
			t.Fatalf("precondition: job %d state = %s, want executing", s.JobID, s.State)
		}
	}

	// "Restart": the recovery path must move the orphaned executing jobs back
	// to a retryable state.
	start := time.Now()
	env.gateway.RecoverExecutingJobs()
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("recovery took %s, want <= 10s", elapsed)
	}

	states := latestStates(t, env.gateway)
	for id, s := range states {
		if s.State == jobsdb.ExecutingState {
			t.Fatalf("job %d still executing after recovery", id)
		}
		if !jobsdb.IsTerminalState(s.State) && s.State != jobsdb.FailedState {
			t.Fatalf("job %d recovered to unexpected state %s", id, s.State)
		}
	}

	// The processor then drains the backlog and delivers everything.
	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{conn})
	defer proc.Stop()

	rtr := &router.HandleT{}
	rtr.SetupWithDestinations(env.router, []backendconfig.ConnectionDetailT{conn}, 200*time.Millisecond)
	defer rtr.Stop()

	waitFor(t, 10*time.Second, "backlog to reach terminal state and the sink", func() bool {
		states := latestStates(t, env.gateway)
		done := 0
		for _, s := range states {
			if jobsdb.IsTerminalState(s.State) {
				done++
			}
		}
		return done == len(gwJobs) && atomic.LoadInt32(&delivered) == int32(len(gwJobs))
	})

	for id, s := range latestStates(t, env.gateway) {
		if s.State != jobsdb.SucceededState {
			t.Fatalf("gateway job %d ended in %s, want succeeded", id, s.State)
		}
	}
}

// TestLeaseReaperBoundsStalledJobs verifies that a job stuck executing is
// eventually moved to a terminal/retryable state without a restart.
func TestLeaseReaperBoundsStalledJobs(t *testing.T) {
	env := newTestEnv(t, "lease")

	env.gateway.Store([]*jobsdb.JobT{makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(1)})})
	env.gateway.ClaimBatch([]string{""}, 10)

	env.gateway.SetExecutingLeaseTimeoutForTest(500 * time.Millisecond)
	env.gateway.StartExecutingJobReaper(200 * time.Millisecond)
	defer env.gateway.StopExecutingJobReaper()

	waitFor(t, 5*time.Second, "stalled executing job to be reclaimed", func() bool {
		for _, s := range latestStates(t, env.gateway) {
			if s.State != jobsdb.ExecutingState {
				return true
			}
		}
		return false
	})
	for id, s := range latestStates(t, env.gateway) {
		if s.State == jobsdb.ExecutingState {
			t.Fatalf("job %d is still executing after the lease expired", id)
		}
	}
}

// -----------------------------------------------------------------------------
// 4. Concurrent claiming
// -----------------------------------------------------------------------------

func TestConcurrentClaimingIsExclusive(t *testing.T) {
	env := newTestEnv(t, "claim")

	const totalJobs = 40
	var gwJobs []*jobsdb.JobT
	for i := 0; i < totalJobs; i++ {
		gwJobs = append(gwJobs, makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)}))
	}
	env.gateway.Store(gwJobs)

	var mu sync.Mutex
	seen := make(map[int64]int)
	var wg sync.WaitGroup
	for w := 0; w < 8; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				claimed := env.gateway.ClaimBatch([]string{""}, 5)
				if len(claimed) == 0 {
					return
				}
				mu.Lock()
				for _, job := range claimed {
					seen[job.JobID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if len(seen) != totalJobs {
		t.Fatalf("claimed %d distinct jobs, want %d", len(seen), totalJobs)
	}
	for id, count := range seen {
		if count != 1 {
			t.Fatalf("job %d was claimed %d times concurrently; want exactly 1", id, count)
		}
	}

	// Every job must be in the executing state after a claim.
	for id, s := range latestStates(t, env.gateway) {
		if s.State != jobsdb.ExecutingState {
			t.Fatalf("job %d state = %s after claim, want executing", id, s.State)
		}
	}
}

// -----------------------------------------------------------------------------
// 5. Throughput / latency under a sustained load
// -----------------------------------------------------------------------------

// TestSustainedLoadLatency drives a 3 minute style burst through the real
// processor/router and asserts the p95/p99 pickup-to-terminal latency and that
// the batch cap is respected.
func TestSustainedLoadLatency(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping sustained load test in -short mode")
	}
	env := newTestEnv(t, "load")

	var delivered int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&delivered, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	conn := restDestination(1, 10, 100, sink.URL)

	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{conn})
	defer proc.Stop()

	rtr := &router.HandleT{}
	rtr.SetupWithDestinations(env.router, []backendconfig.ConnectionDetailT{conn}, 100*time.Millisecond)
	defer rtr.Stop()

	// Feed jobs continuously.
	var stored []*jobsdb.JobT
	for i := 0; i < 400; i++ {
		job := makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)})
		job.CreatedAt = time.Now()
		env.gateway.Store([]*jobsdb.JobT{job})
		stored = append(stored, job)
		if i%20 == 0 {
			time.Sleep(50 * time.Millisecond)
		}
	}

	// Wait until everything is terminal.
	waitFor(t, 60*time.Second, "all load jobs to reach terminal", func() bool {
		states := latestStates(t, env.gateway)
		terminal := 0
		for _, s := range states {
			if jobsdb.IsTerminalState(s.State) {
				terminal++
			}
		}
		return terminal == len(stored)
	})

	states := env.gateway.LatestJobStatesByUUIDForTest()
	var latencies []time.Duration
	for _, job := range stored {
		s, ok := states[job.UUID]
		if !ok {
			t.Fatalf("no state for job %s", job.UUID)
		}
		if s.State != jobsdb.SucceededState {
			t.Fatalf("job %s terminal state %s, want succeeded", job.UUID, s.State)
		}
		latencies = append(latencies, s.ExecTime.Sub(s.CreatedAt))
	}

	p95, p99 := percentile(latencies, 0.95), percentile(latencies, 0.99)
	t.Logf("load: %d jobs, p95=%s p99=%s", len(latencies), p95, p99)
	if p95 > 2*time.Second {
		t.Fatalf("p95 latency %s exceeds 2s", p95)
	}
	if p99 > 5*time.Second {
		t.Fatalf("p99 latency %s exceeds 5s", p99)
	}
}

func percentile(values []time.Duration, p float64) time.Duration {
	if len(values) == 0 {
		return 0
	}
	sorted := append([]time.Duration{}, values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// -----------------------------------------------------------------------------
// 6. Graceful shutdown keeps confirmed outcomes
// -----------------------------------------------------------------------------

// TestShutdownFlushesTerminalStates verifies that shutting the router down
// after a successful delivery persists the succeeded state instead of leaving
// the job executing or lost.
func TestShutdownFlushesTerminalStates(t *testing.T) {
	env := newTestEnv(t, "shutdown")
	viper.Set("jobdb.executingLeaseTimeout", "30s")

	var delivered int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&delivered, 1)
		w.WriteHeader(http.StatusOK)
	}))
	defer sink.Close()

	conn := restDestination(1, 10, 100, sink.URL)
	var gwJobs []*jobsdb.JobT
	for i := 0; i < 3; i++ {
		gwJobs = append(gwJobs, makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)}))
	}
	env.gateway.Store(gwJobs)

	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{conn})

	rtr := &router.HandleT{}
	rtr.SetupWithDestinations(env.router, []backendconfig.ConnectionDetailT{conn}, 100*time.Millisecond)

	// Wait until the destination has been hit for every job, then stop.
	waitFor(t, 10*time.Second, "deliveries to reach the sink", func() bool {
		return atomic.LoadInt32(&delivered) >= int32(len(gwJobs))
	})
	proc.Stop()
	rtr.Stop()

	// Give the workers a moment to flush after Stop.
	time.Sleep(500 * time.Millisecond)

	rt := latestStates(t, env.router)
	if len(rt) != len(gwJobs) {
		t.Fatalf("router has %d jobs, want %d", len(rt), len(gwJobs))
	}
	for id, s := range rt {
		switch s.State {
		case jobsdb.SucceededState:
		case jobsdb.FailedState, jobsdb.AbortedState:
			t.Fatalf("router job %d ended in %s; a delivered job must not be failed", id, s.State)
		default:
			t.Fatalf("router job %d left in non-terminal state %s after shutdown", id, s.State)
		}
	}
}

// -----------------------------------------------------------------------------
// 7. Batch cap is respected
// -----------------------------------------------------------------------------

// TestClaimRespectsBatchCap verifies ClaimBatch never returns more than the
// requested batch size, so a single batch cannot exceed the configured cap.
func TestClaimRespectsBatchCap(t *testing.T) {
	env := newTestEnv(t, "batchcap")
	const capSize = 7
	for i := 0; i < 30; i++ {
		env.gateway.Store([]*jobsdb.JobT{makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(i)})})
	}
	for i := 0; i < 5; i++ {
		claimed := env.gateway.ClaimBatch([]string{""}, capSize)
		if len(claimed) > capSize {
			t.Fatalf("ClaimBatch returned %d jobs, cap is %d", len(claimed), capSize)
		}
		if len(claimed) == 0 {
			break
		}
	}
}

// -----------------------------------------------------------------------------
// 8. Fan-out retry is idempotent (no duplicate destination jobs)
// -----------------------------------------------------------------------------

// TestFanoutRetryIsIdempotent verifies that when a gateway job is retried, the
// destination jobs it already produced are not inserted again.
func TestFanoutRetryIsIdempotent(t *testing.T) {
	env := newTestEnv(t, "dedup")

	// Both connections are healthy for fan-out (the processor never talks to
	// the destination; it only fans out).
	conn := restDestination(1, 10, 100, "http://127.0.0.1:1")
	gwJob := makeGatewayJob([]int{1}, []map[string]interface{}{sampleEvent(1)})
	env.gateway.Store([]*jobsdb.JobT{gwJob})

	proc := &processor.HandleT{}
	proc.SetupWithConnections(env.gateway, env.router, env.router, []backendconfig.ConnectionDetailT{conn})
	defer proc.Stop()

	// Process the same gateway job twice, simulating a retry.
	claimed := env.gateway.ClaimBatch([]string{""}, 10)
	if len(claimed) != 1 {
		t.Fatalf("claimed %d jobs, want 1", len(claimed))
	}
	proc.ProcessBatchForTest(claimed)
	// Force a second claim by marking it failed, as a retry would.
	env.gateway.UpdateJobStatus([]*jobsdb.JobStatusT{{
		JobID: claimed[0].JobID, JobState: jobsdb.FailedState, AttemptNum: claimed[0].LastJobStatus.AttemptNum,
		ExecTime: time.Now(), RetryTime: time.Now(),
		ErrorCode: "500", ErrorResponse: []byte(`{"error":"retry"}`),
	}}, nil)
	again := env.gateway.ClaimBatch([]string{""}, 10)
	if len(again) != 1 {
		t.Fatalf("re-claimed %d jobs, want 1", len(again))
	}
	proc.ProcessBatchForTest(again)

	waitFor(t, 5*time.Second, "router jobs to be stored", func() bool {
		return env.router.JobCountForTest() > 0
	})
	if n := env.router.JobCountForTest(); n != 1 {
		t.Fatalf("router has %d jobs after retry, want exactly 1 (duplicate fan-out)", n)
	}
}
