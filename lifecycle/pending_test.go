package lifecycle

import (
	"context"
	"os"
	"path/filepath"
	"testing"
)

func TestFileStoreRoundTripAndResolution(t *testing.T) {
	dir := t.TempDir()
	store, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}

	rec := BatchRecord{
		UnitRecord: UnitRecord{
			Kind:    "batch",
			Name:    "sms",
			Attempt: 1,
			Outcome: OutcomeFailed,
		},
		Consumer: "sms",
		Events: []PendingEvent{
			{ID: "m1", Outcome: OutcomeSuccess},
			{ID: "m2", Outcome: OutcomeFailed, Body: []byte(`{}`)},
		},
	}
	if err := store.SaveBatch(rec); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store2, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := store2.LoadBatches("sms")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Attempt != 1 || len(got[0].Events) != 2 {
		t.Fatalf("round trip mismatch: %+v", got)
	}

	if err := store2.ResolveBatch("sms", 1); err != nil {
		t.Fatal(err)
	}
	again, err := store2.LoadBatches("sms")
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 0 {
		t.Fatalf("resolved attempt still loads: %+v", again)
	}
	if err := store2.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFileStoreSkipsMalformedLine(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, fileName("batch", "sms"))
	if err := os.WriteFile(path, []byte("{not json\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	store, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	got, err := store.LoadBatches("sms")
	if err != nil {
		t.Fatalf("a torn line poisoned replay: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("unexpected batches: %+v", got)
	}
}

func TestUnitStoreSavesOnlyRedeliverable(t *testing.T) {
	dir := t.TempDir()
	store, err := NewFilePendingStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	coord := New(WithPendingStore(store))

	id, _, cancel, _ := coord.Start(context.Background(), "worker", "w")
	coord.Complete(id, nil)
	cancel()

	units, err := store.LoadUnits("worker", "w")
	if err != nil {
		t.Fatal(err)
	}
	if len(units) != 0 {
		t.Fatalf("success was persisted for redelivery: %+v", units)
	}
}
