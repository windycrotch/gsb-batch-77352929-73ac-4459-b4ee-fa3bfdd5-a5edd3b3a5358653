package cook

import (
	"errors"
	"sync"
	"testing"
)

func newTestRegistry() *JobRegistry {
	return NewJobRegistry()
}

func TestJobRegistry_CancelActiveJobOnce(t *testing.T) {
	r := newTestRegistry()
	cancelled := make(chan struct{}, 2)
	r.RegisterActive("job-1", func() {
		cancelled <- struct{}{}
	})

	ack, ok := r.RequestCancel("job-1")
	if !ok {
		t.Fatal("expected active job to be known")
	}
	if !ack.Acknowledged || !ack.Cancelled {
		t.Fatalf("first cancel should dispatch, got %+v", ack)
	}

	// The bound cancel function must be invoked exactly once.
	select {
	case <-cancelled:
	default:
		t.Fatal("cancel function was not invoked")
	}

	// Duplicate request while still active: no second dispatch, stable ack.
	ack2, ok := r.RequestCancel("job-1")
	if !ok {
		t.Fatal("duplicate request should still resolve")
	}
	if ack2.Cancelled {
		t.Error("duplicate cancel must not report a new dispatch")
	}
	if !ack2.WasCancelled {
		t.Error("duplicate cancel should report the job was already cancelling")
	}
	select {
	case <-cancelled:
		t.Error("cancel function invoked twice")
	default:
	}
}

func TestJobRegistry_FinishedJobIdempotent(t *testing.T) {
	r := newTestRegistry()
	r.RegisterActive("job-done", func() {})
	r.finish("job-done")

	ack, ok := r.RequestCancel("job-done")
	if !ok {
		t.Fatal("finished job should still be known for idempotent answers")
	}
	if !ack.Acknowledged || !ack.Terminal {
		t.Fatalf("expected terminal ack, got %+v", ack)
	}
	if ack.Cancelled {
		t.Error("a finished job must not be cancelled again")
	}
	if ack.WasCancelled {
		t.Error("job finished normally, WasCancelled should be false")
	}
}

func TestJobRegistry_FinishedCancelledJob(t *testing.T) {
	r := newTestRegistry()
	r.RegisterActive("job-x", func() {})
	if _, ok := r.RequestCancel("job-x"); !ok {
		t.Fatal("cancel failed")
	}
	r.finish("job-x")

	ack, ok := r.RequestCancel("job-x")
	if !ok {
		t.Fatal("cancelled job should remain known")
	}
	if !ack.Terminal || !ack.WasCancelled {
		t.Errorf("expected terminal+was_cancelled, got %+v", ack)
	}
}

func TestJobRegistry_UnknownJob(t *testing.T) {
	r := newTestRegistry()
	ack, ok := r.RequestCancel("ghost")
	if ok {
		t.Error("unknown job should not resolve as known")
	}
	if ack.Acknowledged {
		t.Error("unknown job must not be acknowledged")
	}
}

func TestJobRegistry_ConcurrentCancelsSingleDispatch(t *testing.T) {
	r := NewJobRegistry()
	var dispatchCount int
	var mu sync.Mutex
	r.RegisterActive("race-job", func() {
		mu.Lock()
		dispatchCount++
		mu.Unlock()
	})

	const n = 50
	var wg sync.WaitGroup
	results := make([]CancelAck, n)
	wg.Add(n)
	for i := range n {
		go func(idx int) {
			defer wg.Done()
			ack, _ := r.RequestCancel("race-job")
			results[idx] = ack
		}(i)
	}
	wg.Wait()

	dispatched := 0
	for _, ack := range results {
		if ack.Cancelled {
			dispatched++
		}
	}
	if dispatched != 1 {
		t.Errorf("exactly one caller should dispatch, got %d", dispatched)
	}
	if dispatchCount != 1 {
		t.Errorf("cancel func invoked %d times, want 1", dispatchCount)
	}
}

func TestJobRegistry_FinishedHistoryBounded(t *testing.T) {
	r := NewJobRegistry()
	for i := range maxFinishedRemembered + 10 {
		r.RegisterActive(jobIDFor(i), func() {})
		r.finish(jobIDFor(i))
	}
	r.mu.Lock()
	got := len(r.finished)
	r.mu.Unlock()
	if got > maxFinishedRemembered {
		t.Errorf("finished history grew to %d, bound is %d", got, maxFinishedRemembered)
	}
	// The oldest entries must have been evicted.
	if _, known := r.finished[jobIDFor(0)]; known {
		t.Error("oldest finished entry should have been evicted")
	}
}

func TestJobRegistry_ActiveCount(t *testing.T) {
	r := NewJobRegistry()
	if r.ActiveCount() != 0 {
		t.Fatal("fresh registry should have no active jobs")
	}
	r.Register("a")
	r.Register("b")
	if r.ActiveCount() != 2 {
		t.Errorf("ActiveCount = %d, want 2", r.ActiveCount())
	}
	r.finish("a")
	if r.ActiveCount() != 1 {
		t.Errorf("ActiveCount after finish = %d, want 1", r.ActiveCount())
	}
}

func TestErrJobCancelledSentinel(t *testing.T) {
	if ErrJobCancelled == nil {
		t.Fatal("ErrJobCancelled must be defined")
	}
	if !errors.Is(ErrJobCancelled, ErrJobCancelled) {
		t.Error("sentinel should match itself")
	}
}

func TestStepCancelledValue(t *testing.T) {
	// StepCancelled must remain a distinct, stable enum value after
	// StepSkipped so existing persisted values keep their meaning.
	if StepCancelled <= StepSkipped {
		t.Error("StepCancelled must be defined after StepSkipped")
	}
}

func jobIDFor(i int) string {
	return "hist-job-" + string(rune('a'+i%26)) + "-" + itoa(i)
}

// itoa avoids pulling in strconv just for test labels.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	var buf [12]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[pos:])
}
