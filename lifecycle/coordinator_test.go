package lifecycle

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func newTestCoordinator(t *testing.T, grace time.Duration) *Coordinator {
	t.Helper()
	return New(WithGrace(grace))
}

// After BeginShutdown, no new work starts and every refusal is counted.
func TestStartRejectedAndCountedAfterShutdown(t *testing.T) {
	coord := newTestCoordinator(t, 100*time.Millisecond)
	coord.BeginShutdown()

	for i := 0; i < 5; i++ {
		_, _, cancel, err := coord.Start(context.Background(), "worker", "w")
		if !errors.Is(err, ErrShuttingDown) {
			t.Fatalf("refusal %d did not wrap ErrShuttingDown: %v", i, err)
		}
		cancel()
	}
	if got := coord.RejectedCount(); got != 5 {
		t.Fatalf("rejection count = %d, want 5", got)
	}
	if coord.ActiveCount() != 0 {
		t.Fatalf("rejected work must not become active, got %d", coord.ActiveCount())
	}
}

// A unit still running when the grace ends is marked incomplete, and its late
// result cannot turn the record into success.
func TestOverdueUnitMarkedIncompleteNotSuccess(t *testing.T) {
	coord := newTestCoordinator(t, 80*time.Millisecond)

	id, ctx, cancel, err := coord.Start(context.Background(), "worker", "slow")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()

	coord.BeginShutdown()

	// Simulate a worker that ignores cancellation and finishes "successfully"
	// well after the grace ended.
	select {
	case <-ctx.Done():
	case <-time.After(time.Second):
		t.Fatal("grace context was never cancelled")
	}
	time.Sleep(40 * time.Millisecond)
	rec := coord.Complete(id, nil)

	if rec.Outcome != OutcomeIncomplete {
		t.Fatalf("overdue unit outcome = %q, want incomplete", rec.Outcome)
	}
	if coord.Snapshot().ByOutcome[OutcomeSuccess] != 0 {
		t.Fatal("an unfinished unit was counted as a success")
	}
	if coord.ActiveCount() != 0 {
		t.Fatalf("unit still active after terminal record: %d", coord.ActiveCount())
	}
}

// A unit that finishes within the grace keeps its genuine outcome.
func TestUnitFinishingWithinGraceKeepsOutcome(t *testing.T) {
	coord := newTestCoordinator(t, time.Second)

	id, _, cancel, err := coord.Start(context.Background(), "worker", "fast")
	if err != nil {
		t.Fatal(err)
	}
	coord.BeginShutdown()
	rec := coord.Complete(id, nil)
	cancel()

	if rec.Outcome != OutcomeSuccess {
		t.Fatalf("grace-finished unit = %q, want success", rec.Outcome)
	}
}

// A worker error is Failed; a context error observed inside the grace (the
// worker cooperated with cancellation) is Cancelled.
func TestOutcomesFailedAndCancelled(t *testing.T) {
	coord := newTestCoordinator(t, time.Second)

	id1, _, cancel1, _ := coord.Start(context.Background(), "worker", "broken")
	rec1 := coord.Complete(id1, errors.New("boom"))
	cancel1()
	if rec1.Outcome != OutcomeFailed {
		t.Fatalf("error outcome = %q, want failed", rec1.Outcome)
	}

	id2, ctx2, cancel2, _ := coord.Start(context.Background(), "worker", "cooperative")
	_ = ctx2
	rec2 := coord.Complete(id2, context.Canceled)
	cancel2()
	if rec2.Outcome != OutcomeCancelled {
		t.Fatalf("cancelled outcome = %q, want cancelled", rec2.Outcome)
	}
}

// Every redeliverable outcome except success must replay.
func TestOutcomeRedeliverable(t *testing.T) {
	for _, o := range []Outcome{OutcomeFailed, OutcomeCancelled, OutcomeIncomplete, OutcomeRejected} {
		if !o.Redeliverable() {
			t.Errorf("%q must be redeliverable", o)
		}
	}
	if OutcomeSuccess.Redeliverable() {
		t.Error("success must not be redelivered")
	}
}

// Repeated BeginShutdown must not re-arm the grace or reset state.
func TestDoubleBeginShutdownIsIdempotent(t *testing.T) {
	coord := newTestCoordinator(t, 60*time.Millisecond)
	coord.BeginShutdown()
	first := coord.Snapshot().SignalAt
	time.Sleep(20 * time.Millisecond)
	coord.BeginShutdown()
	if got := coord.Snapshot().SignalAt; !got.Equal(first) {
		t.Fatalf("signal time moved on second shutdown: %v != %v", got, first)
	}
}

// Supervise contains panics into a failed record instead of crashing.
func TestSuperviseContainsPanic(t *testing.T) {
	coord := newTestCoordinator(t, time.Second)
	rec := Supervise(context.Background(), coord, "worker", "panicky", func(context.Context) error {
		panic("boom")
	})
	if rec.Outcome != OutcomeFailed {
		t.Fatalf("panic outcome = %q, want failed", rec.Outcome)
	}
}

func TestSuperviseRejectedAfterShutdown(t *testing.T) {
	coord := newTestCoordinator(t, time.Second)
	coord.BeginShutdown()
	ran := false
	rec := Supervise(context.Background(), coord, "worker", "x", func(context.Context) error {
		ran = true
		return nil
	})
	if rec.Outcome != OutcomeRejected || ran {
		t.Fatalf("rejected supervise ran=%v record=%+v", ran, rec)
	}
}

// Concurrent starts: the accepted count and the bookkeeping must stay exact.
func TestConcurrentStartsAreCountedExactly(t *testing.T) {
	coord := newTestCoordinator(t, 5*time.Second)
	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			rec := Supervise(context.Background(), coord, "worker",
				fmt.Sprintf("w%d", i%8), func(ctx context.Context) error {
					time.Sleep(time.Duration(i%5) * time.Millisecond)
					return nil
				})
			if rec.Outcome != OutcomeSuccess {
				t.Errorf("unit %d outcome %q", i, rec.Outcome)
			}
		}(i)
	}
	wg.Wait()
	snap := coord.Snapshot()
	if snap.Accepted != n {
		t.Fatalf("accepted = %d, want %d", snap.Accepted, n)
	}
	if snap.ByOutcome[OutcomeSuccess] != n {
		t.Fatalf("successes = %d, want %d", snap.ByOutcome[OutcomeSuccess], n)
	}
}

// The observer must receive grace-deadline incomplete events, not just normal
// completions and rejections. A missing terminal event is how an unfinished
// unit becomes invisible to metrics and logs.
func TestObserverReceivesIncompleteEvents(t *testing.T) {
	var mu sync.Mutex
	seen := map[Outcome]int{}
	coord := New(WithGrace(50*time.Millisecond), WithEventObserver(func(r UnitRecord) {
		mu.Lock()
		seen[r.Outcome]++
		mu.Unlock()
	}))

	for i := 0; i < 3; i++ {
		go func() {
			Supervise(context.Background(), coord, "worker", "stuck", func(ctx context.Context) error {
				time.Sleep(time.Second) // deliberately ignores cancellation
				return nil
			})
		}()
	}
	time.Sleep(20 * time.Millisecond)
	coord.BeginShutdown()
	if !coord.WaitForTerminal(time.Second) {
		t.Fatal("drain did not finish")
	}

	mu.Lock()
	defer mu.Unlock()
	if seen[OutcomeIncomplete] != 3 {
		t.Fatalf("observer saw incomplete=%d, want 3; all seen=%v", seen[OutcomeIncomplete], seen)
	}
}

// A panicking observer must not wedge the drain: terminal delivery still
// releases its reservation, so WaitForTerminal returns rather than hanging.
func TestPanickingObserverDoesNotWedgeDrain(t *testing.T) {
	coord := New(WithGrace(50*time.Millisecond), WithEventObserver(func(UnitRecord) {
		panic("observer boom")
	}))

	go func() {
		Supervise(context.Background(), coord, "worker", "w", func(context.Context) error {
			time.Sleep(time.Second)
			return nil
		})
	}()
	time.Sleep(20 * time.Millisecond)
	coord.BeginShutdown()
	if !coord.WaitForTerminal(time.Second) {
		t.Fatal("a panicking observer wedged WaitForTerminal")
	}
}

// The full coordinated shutdown drains within its budgets and reports every
// terminal state.
func TestShutdownDrainsWithinGrace(t *testing.T) {
	coord := newTestCoordinator(t, 100*time.Millisecond)

	var completed, stuck int64
	// Fast workers finish inside the grace.
	for i := 0; i < 10; i++ {
		go func() {
			Supervise(context.Background(), coord, "worker", "fast", func(ctx context.Context) error {
				atomic.AddInt64(&completed, 1)
				return nil
			})
		}()
	}
	// Stuck workers ignore cancellation and must be marked incomplete.
	for i := 0; i < 4; i++ {
		go func() {
			id, _, cancel, err := coord.Start(context.Background(), "worker", "stuck")
			if err != nil {
				return
			}
			atomic.AddInt64(&stuck, 1)
			time.Sleep(500 * time.Millisecond)
			coord.Complete(id, nil)
			cancel()
		}()
	}
	time.Sleep(30 * time.Millisecond) // let all units register

	report := Shutdown(coord, nil)
	if report.TimedOut {
		t.Fatal("shutdown timed out")
	}
	if report.Snapshot.Active != 0 {
		t.Fatalf("%d units never reached a terminal state", report.Snapshot.Active)
	}
	if report.Snapshot.ByOutcome[OutcomeIncomplete] != atomic.LoadInt64(&stuck) {
		t.Fatalf("incomplete = %d, want %d", report.Snapshot.ByOutcome[OutcomeIncomplete], atomic.LoadInt64(&stuck))
	}
	if report.Snapshot.ByOutcome[OutcomeSuccess] != atomic.LoadInt64(&completed) {
		t.Fatalf("success = %d, want %d", report.Snapshot.ByOutcome[OutcomeSuccess], atomic.LoadInt64(&completed))
	}
}
