package lifecycle

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// One failing record in a batch must not mark the others, and the batch as a
// whole must never be all-success.
func TestBatchPerRecordOutcomes(t *testing.T) {
	coord := New(WithGrace(time.Second))
	boom := errors.New("downstream refused")

	var handled []string
	var mu sync.Mutex
	proc := NewBatchProcessor(coord, nil, func(ctx context.Context, ev Event) error {
		mu.Lock()
		handled = append(handled, ev.ID)
		mu.Unlock()
		if ev.ID == "m2" {
			return boom
		}
		return nil
	})

	res := proc.DispatchBatch(context.Background(), "sms", []Event{
		{ID: "m1"}, {ID: "m2"}, {ID: "m3"},
	})

	if res.Succeeded() {
		t.Fatal("a batch with a failed record reported all-success")
	}
	ids := res.FailedIDs()
	if len(ids) != 1 || ids[0] != "m2" {
		t.Fatalf("redelivery set = %v, want [m2]", ids)
	}
	for _, o := range res.Outcomes {
		want := OutcomeSuccess
		if o.ID == "m2" {
			want = OutcomeFailed
		}
		if o.Outcome != want {
			t.Errorf("record %s = %q, want %q", o.ID, o.Outcome, want)
		}
	}
	if len(handled) != 3 {
		t.Errorf("the failing record stopped the batch; handled %v", handled)
	}
}

// A panicking handler fails one record, not the batch.
func TestBatchPanicContainedToOneRecord(t *testing.T) {
	coord := New(WithGrace(time.Second))
	proc := NewBatchProcessor(coord, nil, func(ctx context.Context, ev Event) error {
		if ev.ID == "m2" {
			panic("explode")
		}
		return nil
	})

	res := proc.DispatchBatch(context.Background(), "sms",
		[]Event{{ID: "m1"}, {ID: "m2"}, {ID: "m3"}})

	if len(res.FailedIDs()) != 1 || res.FailedIDs()[0] != "m2" {
		t.Fatalf("panic redelivery set = %v", res.FailedIDs())
	}
}

// When the grace ends mid-batch, unattempted records are cancelled and the
// batch is incomplete — never success — and every unfinished record replays.
func TestBatchCancelledAtGraceMarksUnattempted(t *testing.T) {
	coord := New(WithGrace(60 * time.Millisecond))
	proc := NewBatchProcessor(coord, nil, func(ctx context.Context, ev Event) error {
		if ev.ID == "m3" {
			// The third record is still in flight when the grace ends; the
			// handler cooperates with its context rather than finishing.
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})

	done := make(chan BatchResult, 1)
	go func() {
		done <- proc.DispatchBatch(context.Background(), "sms",
			[]Event{{ID: "m1"}, {ID: "m2"}, {ID: "m3"}, {ID: "m4"}})
	}()
	time.Sleep(20 * time.Millisecond)
	coord.BeginShutdown()
	res := <-done

	if res.Unit.Outcome != OutcomeCancelled && res.Unit.Outcome != OutcomeIncomplete {
		t.Fatalf("batch unit = %q, want cancelled or incomplete", res.Unit.Outcome)
	}
	if res.Succeeded() {
		t.Fatal("a batch interrupted by shutdown reported all-success")
	}
	// m1 and m2 genuinely succeeded; m3 (cancelled mid-handler) and m4 (never
	// attempted) must both be in the redelivery set.
	ids := res.FailedIDs()
	if len(ids) != 2 || ids[0] != "m3" || ids[1] != "m4" {
		t.Fatalf("redelivery set = %v, want [m3 m4]", ids)
	}
}

// A batch offered after shutdown began is rejected as a whole and counted.
func TestBatchRejectedAfterShutdown(t *testing.T) {
	coord := New(WithGrace(time.Second))
	proc := NewBatchProcessor(coord, nil, func(context.Context, Event) error {
		t.Error("handler must not run after the gate closed")
		return nil
	})
	coord.BeginShutdown()

	res := proc.DispatchBatch(context.Background(), "sms",
		[]Event{{ID: "m1"}, {ID: "m2"}})

	if res.Unit.Outcome != OutcomeRejected {
		t.Fatalf("batch = %q, want rejected", res.Unit.Outcome)
	}
	if len(res.FailedIDs()) != 2 {
		t.Fatalf("rejected batch redelivery set = %v", res.FailedIDs())
	}
	if coord.RejectedCount() == 0 {
		t.Fatal("rejected batch was not counted")
	}
}

// Durable redelivery: an unfinished batch stored on one "process" is read back
// after restart and only its non-success records are replayed; success then
// resolves the stored attempt so it does not replay forever.
func TestRedeliveryAfterRestart(t *testing.T) {
	dir := t.TempDir()

	store, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	coord := New(WithGrace(time.Second), WithPendingStore(store))

	var attempts int
	proc := NewBatchProcessor(coord, store, func(ctx context.Context, ev Event) error {
		attempts++
		if ev.ID == "m2" {
			return errors.New("not yet")
		}
		return nil
	})

	first := proc.DispatchBatch(context.Background(), "sms",
		[]Event{{ID: "m1"}, {ID: "m2"}, {ID: "m3"}})
	if first.Succeeded() {
		t.Fatal("precondition: m2 fails")
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Simulate restart: fresh coordinator and processor over the same directory.
	store2, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	coord2 := New(WithGrace(time.Second), WithPendingStore(store2))
	proc2 := NewBatchProcessor(coord2, store2, func(ctx context.Context, ev Event) error {
		if ev.ID != "m2" {
			t.Fatalf("record %s was redelivered though it had succeeded", ev.ID)
		}
		return nil // m2 now succeeds
	})

	unresolved, err := proc2.RedeliverAll(context.Background(), "sms")
	if err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if len(unresolved) != 0 {
		t.Fatalf("records still unresolved after successful replay: %v", unresolved)
	}

	// A second restart must find nothing to replay.
	remaining, err := store2.LoadBatches("sms")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Fatalf("resolved batch replayed again: %+v", remaining)
	}
	if err := store2.Close(); err != nil {
		t.Fatal(err)
	}
}
