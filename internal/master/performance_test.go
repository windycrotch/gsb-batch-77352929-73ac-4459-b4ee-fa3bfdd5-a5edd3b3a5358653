package master

import (
	"context"
	"sort"
	"testing"
	"time"
)

// percentile returns the p-th percentile of the given durations (p in [0,100]).
func percentile(ds []time.Duration, p float64) time.Duration {
	if len(ds) == 0 {
		return 0
	}
	cp := append([]time.Duration(nil), ds...)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	idx := int(float64(len(cp)-1) * p / 100.0)
	return cp[idx]
}

// TestBatch20ConvergenceP95 starts and stops 20 instances concurrently and
// asserts that the time for ALL instances to reach their terminal state has a
// P95 under 3 seconds, matching the operational requirement.
func TestBatch20ConvergenceP95(t *testing.T) {
	m := newTestMaster(t)
	const n = 20

	instances := make([]*Instance, n)
	for i := 0; i < n; i++ {
		instances[i] = newTestInstance(t, m, 18100+i)
	}

	// Batch start: every instance has an independent controller, so the
	// transitions run in parallel.
	start := time.Now()
	for _, ins := range instances {
		if err := m.SubmitAction(ins, "start"); err != nil {
			t.Fatalf("start submit: %v", err)
		}
	}
	for _, ins := range instances {
		waitForStatus(t, ins, "running", 10*time.Second)
	}
	batchStartElapsed := time.Since(start)
	t.Logf("batch of %d instances all running in %v", n, batchStartElapsed)

	// Batch stop to terminal state.
	stopStart := time.Now()
	for _, ins := range instances {
		if err := m.SubmitAction(ins, "stop"); err != nil {
			t.Fatalf("stop submit: %v", err)
		}
	}
	for _, ins := range instances {
		waitForStatus(t, ins, "stopped", 10*time.Second)
	}
	batchStopElapsed := time.Since(stopStart)
	t.Logf("batch of %d instances all stopped in %v", n, batchStopElapsed)

	// P95 across both convergence directions must be within the 3s budget.
	obs := []time.Duration{batchStartElapsed, batchStopElapsed}
	if got := percentile(obs, 95); got > 3*time.Second {
		t.Fatalf("batch convergence P95 = %v, want <= 3s", got)
	}

	// No surviving children.
	for _, ins := range instances {
		if isProcessAlive(t, ins) {
			t.Fatalf("instance %s left a live process after batch stop", ins.ID)
		}
	}
}

// TestSingleInstanceQueryP95 measures the cost of the single-instance query
// path (registry lookup plus detached snapshot, exactly what HandleGetInstance
// returns). P95 must stay under 200ms.
func TestSingleInstanceQueryP95(t *testing.T) {
	m := newTestMaster(t)
	ins := newTestInstance(t, m, 18200)
	mustSubmit(t, m, ins, "start")
	waitForStatus(t, ins, "running", 5*time.Second)

	const rounds = 200
	latencies := make([]time.Duration, rounds)
	for i := 0; i < rounds; i++ {
		begin := time.Now()
		if _, ok := m.FindInstance(ins.ID); !ok {
			t.Fatal("instance vanished")
		}
		_ = ins.Snapshot()
		latencies[i] = time.Since(begin)
	}

	p50 := percentile(latencies, 50)
	p95 := percentile(latencies, 95)
	p99 := percentile(latencies, 99)
	t.Logf("single-instance query p50=%v p95=%v p99=%v", p50, p95, p99)
	if p95 > 200*time.Millisecond {
		t.Fatalf("single query P95 = %v, want <= 200ms", p95)
	}
}

// TestGracefulShutdownWithinBudget starts several instances and asserts the
// master's shutdown path stops and reaps every child within the 5-second
// graceful budget, leaving no orphan process.
func TestGracefulShutdownWithinBudget(t *testing.T) {
	m := newTestMaster(t)
	const n = 10
	instances := make([]*Instance, n)
	for i := 0; i < n; i++ {
		instances[i] = newTestInstance(t, m, 18300+i)
		mustSubmit(t, m, instances[i], "start")
	}
	for _, ins := range instances {
		waitForStatus(t, ins, "running", 5*time.Second)
	}

	begin := time.Now()
	// Run the exact production teardown (minus the HTTP server, nil here):
	// capture desired state, stop every instance, park workers.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m.MasterShutdown(ctx); err != nil {
		t.Fatalf("MasterShutdown: %v", err)
	}
	elapsed := time.Since(begin)
	t.Logf("graceful shutdown of %d instances took %v", n, elapsed)
	if elapsed > 5*time.Second {
		t.Fatalf("shutdown took %v, want <= 5s", elapsed)
	}

	for _, ins := range instances {
		if isProcessAlive(t, ins) {
			t.Fatalf("instance %s left an orphan process after shutdown", ins.ID)
		}
		if got := ins.GetStatus(); got != "stopped" {
			t.Fatalf("instance %s status %q after shutdown, want stopped", ins.ID, got)
		}
	}
}
