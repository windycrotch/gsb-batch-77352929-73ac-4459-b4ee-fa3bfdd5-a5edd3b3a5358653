package ginboot

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klass-lk/ginboot/lifecycle"
)

// After the gate closes, a scheduled run is refused rather than started, and
// the refusal is observable both as an error and as a counter.
func TestSchedulerRejectsRunsAfterShutdownBegan(t *testing.T) {
	scheduler := NewScheduler(nil)
	var ran atomic.Int32
	scheduler.RegisterTask(TaskOptions{Name: "gate-watch"}, func(ctx context.Context) error {
		ran.Add(1)
		return nil
	})

	scheduler.Coordinator().BeginShutdown()
	err := scheduler.ExecuteWorkerByName(context.Background(), "gate-watch")
	if err == nil {
		t.Fatal("a run after shutdown began was accepted")
	}
	if !errors.Is(err, lifecycle.ErrShuttingDown) {
		t.Fatalf("refusal should wrap lifecycle.ErrShuttingDown, got %v", err)
	}
	if ran.Load() != 0 {
		t.Fatal("the worker executed after the gate closed")
	}
	if got := scheduler.Coordinator().RejectedCount(); got != 1 {
		t.Fatalf("rejection count = %d, want 1", got)
	}
}

// Two invocations of the same worker must never run in parallel; the second is
// skipped with a distinguishable counter rather than queued or dropped.
func TestSchedulerOverlapIsSkippedAndCounted(t *testing.T) {
	scheduler := NewScheduler(nil)
	release := make(chan struct{})
	var concurrent atomic.Int32
	var maxConcurrent atomic.Int32

	scheduler.RegisterTask(TaskOptions{Name: "single-flight", SkipOverlaps: true}, func(ctx context.Context) error {
		cur := concurrent.Add(1)
		for {
			old := maxConcurrent.Load()
			if cur <= old || maxConcurrent.CompareAndSwap(old, cur) {
				break
			}
		}
		<-release
		concurrent.Add(-1)
		return nil
	})
	task := scheduler.GetTasks()["single-flight"]

	started := make(chan struct{})
	go func() {
		_ = scheduler.executeTaskSafe(context.Background(), task)
	}()
	// Wait until the first run holds the guard.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) && concurrent.Load() == 0 {
		time.Sleep(time.Millisecond)
	}
	if concurrent.Load() != 1 {
		t.Fatal("precondition: first run never started")
	}

	before := scheduler.SkippedOverlaps()
	err := scheduler.executeTaskSafe(context.Background(), task)
	if err != nil {
		t.Fatalf("a skipped overlap must not be an error, got %v", err)
	}
	if scheduler.SkippedOverlaps() != before+1 {
		t.Fatalf("skip counter = %d, want %d", scheduler.SkippedOverlaps(), before+1)
	}
	if maxConcurrent.Load() != 1 {
		t.Fatalf("worker ran %d times concurrently", maxConcurrent.Load())
	}

	close(release)
}

// A worker still running when the grace ends is recorded incomplete rather
// than success, even when it ignores cancellation and returns nil.
func TestSchedulerOverdueRunIsIncompleteNotSuccess(t *testing.T) {
	scheduler := NewScheduler(nil)
	scheduler.BindCoordinator(lifecycle.New(lifecycle.WithGrace(80 * time.Millisecond)))

	scheduler.RegisterTask(TaskOptions{Name: "stuck"}, func(ctx context.Context) error {
		select {
		case <-time.After(500 * time.Millisecond):
		case <-ctx.Done():
			// Ignore cancellation deliberately, to prove the outcome is fixed
			// by the grace regardless of worker cooperation.
			time.Sleep(200 * time.Millisecond)
		}
		return nil
	})
	task := scheduler.GetTasks()["stuck"]

	done := make(chan error, 1)
	go func() { done <- scheduler.executeTaskSafe(context.Background(), task) }()

	time.Sleep(30 * time.Millisecond)
	scheduler.Stop(2 * time.Second)

	err := <-done
	if err == nil {
		t.Fatal("an overdue run reported success")
	}
	if !errors.Is(err, ErrIncomplete) {
		t.Fatalf("overdue run error = %v, want wrapping ErrIncomplete", err)
	}
	snap := scheduler.Coordinator().Snapshot()
	if snap.ByOutcome[lifecycle.OutcomeIncomplete] == 0 &&
		snap.ByOutcome[lifecycle.OutcomeCancelled] == 0 {
		t.Fatalf("no incomplete/cancelled outcome recorded: %+v", snap.ByOutcome)
	}
}

// A batch offered after shutdown began is refused whole: every record is
// reported failed so the source redelivers, and the refusal is counted.
func TestDispatchRejectsNewBatchesAfterShutdown(t *testing.T) {
	registry := newTestRegistry(t, queueConsumerFor("sms", "sms", true))
	registry.Coordinator().BeginShutdown()

	result := registry.Dispatch(context.Background(),
		registry.All()[0],
		[]Event{{ID: "m1"}, {ID: "m2"}})

	if len(result.FailedIDs) != 2 {
		t.Fatalf("a refused batch acknowledged records: %v", result.FailedIDs)
	}
	if registry.Coordinator().RejectedCount() == 0 {
		t.Fatal("the refused batch was not counted")
	}
}

// With a durable pending store, a partial failure is replayed on restart and
// only the failed record is redelivered; success then resolves the attempt so
// it never replays again.
func TestDispatchDurableRedeliveryAfterRestart(t *testing.T) {
	dir := t.TempDir()
	store, err := lifecycle.NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}

	// First life: one poison record.
	registry := newTestRegistry(t, queueConsumerFor("sms", "sms", true))
	registry.BindPendingStore(store)
	consumer := registry.All()[0]
	first := registry.Dispatch(context.Background(), consumer, []Event{
		{ID: "m1", Body: []byte(`{}`)},
		{ID: "m2", Body: []byte(`{}`)},
	})
	if len(first.FailedIDs) != 1 || first.FailedIDs[0] != "m2" {
		t.Fatalf("first life failures = %v", first.FailedIDs)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Second life over the same directory.
	store2, err := lifecycle.NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	registry2 := newTestRegistry(t, queueConsumerFor("sms", "sms", true))
	registry2.BindPendingStore(store2)
	report := registry2.ReplayPendingBatches(context.Background())
	cr := report.ByConsumer["sms"]
	if cr.ResolvedBatches != 1 || cr.UnresolvedRecords != 0 {
		t.Fatalf("replay report = %+v", cr)
	}

	remaining, err := store2.LoadBatches("sms")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("resolved batch surfaced again: %+v", remaining)
	}
	if err := store2.Close(); err != nil {
		t.Fatal(err)
	}
}

// The shared coordinator means one shutdown gates workers and consumers
// together, and the snapshot endpoint has data to render.
func TestServerSharesOneCoordinator(t *testing.T) {
	server := New()
	if server.Scheduler().Coordinator() != server.Consumers().Coordinator() {
		t.Fatal("scheduler and consumers were given different gates")
	}
	snap := server.lifecycleSnapshot()
	if snap.ShuttingDown {
		t.Fatal("a fresh server must not be shutting down")
	}
	if snap.Grace == "" {
		t.Fatal("the snapshot did not report its grace")
	}

	server.sharedCoordinator().BeginShutdown()
	if !server.lifecycleSnapshot().ShuttingDown {
		t.Fatal("the snapshot did not observe the closed gate")
	}
}

// The full coordinated shutdown returns within the exit budget even when every
// in-flight unit ignores cancellation.
func TestShutdownBudgetHoldsWithUncooperativeWork(t *testing.T) {
	coord := lifecycle.New(lifecycle.WithGrace(100 * time.Millisecond))
	for i := 0; i < 8; i++ {
		i := i
		go func() {
			lifecycle.Supervise(context.Background(), coord, "worker",
				fmt.Sprintf("w%d", i), func(ctx context.Context) error {
					time.Sleep(time.Second)
					return nil
				})
		}()
	}
	time.Sleep(30 * time.Millisecond)

	start := time.Now()
	report := lifecycle.Shutdown(coord, lifecycle.DefaultLogger())
	elapsed := time.Since(start)

	if report.TimedOut {
		t.Fatal("drain timed out")
	}
	if elapsed > lifecycle.ExitBudget {
		t.Fatalf("shutdown took %s, budget %s", elapsed, lifecycle.ExitBudget)
	}
	if report.Snapshot.Active != 0 {
		t.Fatalf("%d units left active", report.Snapshot.Active)
	}
	if report.Snapshot.ByOutcome[lifecycle.OutcomeIncomplete] != 8 {
		t.Fatalf("incomplete outcomes = %d, want 8", report.Snapshot.ByOutcome[lifecycle.OutcomeIncomplete])
	}
}
