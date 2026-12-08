package execstore

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPersistence_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "executions.json")

	s, err := NewStoreWithPersistence(10, path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	s.Add(Record{RequestID: "req-1", Status: StatusRunning, StartedAt: time.Now()})
	s.Complete("req-1", StatusSucceeded, 0, "")
	s.Add(Record{RequestID: "req-2", Status: StatusRunning, StartedAt: time.Now()})
	s.Complete("req-2", StatusFailed, 3, "boom")
	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	reopened, err := NewStoreWithPersistence(10, path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()

	if got := reopened.Count(); got != 2 {
		t.Fatalf("expected 2 records after reload, got %d", got)
	}
	rec, ok := reopened.Lookup("req-2")
	if !ok {
		t.Fatal("req-2 missing after reload")
	}
	if rec.Status != StatusFailed || rec.ExitCode != 3 || rec.Error != "boom" {
		t.Errorf("req-2 not preserved: %+v", rec)
	}
}

func TestPersistence_InterruptedRunningFinalizedOnLoad(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "executions.json")

	// Simulate a process killed while a task was running: write the snapshot
	// directly, bypassing the graceful Close.
	s := NewStore(10)
	s.Add(Record{RequestID: "req-run", Status: StatusRunning, StartedAt: time.Now()})
	s.Add(Record{RequestID: "req-done", Status: StatusSucceeded, StartedAt: time.Now()})
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	data := marshalSnapshot(s.snapshot())
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write snapshot: %v", err)
	}

	reopened, err := NewStoreWithPersistence(10, path)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer reopened.Close()

	if reopened.RunningCount() != 0 {
		t.Fatalf("a reloaded snapshot must not keep running records, got %d", reopened.RunningCount())
	}
	rec, ok := reopened.Lookup("req-run")
	if !ok {
		t.Fatal("req-run missing after reload")
	}
	if rec.Status != StatusFailed {
		t.Errorf("interrupted record should be failed, got %s", rec.Status)
	}
	if rec.Error != InterruptedError {
		t.Errorf("interrupted record should explain why, got %q", rec.Error)
	}
	if rec.ExitCode != -1 {
		t.Errorf("interrupted record exit code should be -1, got %d", rec.ExitCode)
	}
}

func TestPersistence_DuplicateRequestIDKeptOnceAfterReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "executions.json")

	s, err := NewStoreWithPersistence(10, path)
	if err != nil {
		t.Fatal(err)
	}
	if _, inserted := s.Add(Record{RequestID: "dup", Status: StatusRunning, StartedAt: time.Now()}); !inserted {
		t.Fatal("first add should insert")
	}
	if _, inserted := s.Add(Record{RequestID: "dup", Status: StatusRunning, StartedAt: time.Now()}); inserted {
		t.Fatal("duplicate add must not insert a second record")
	}
	_ = s.Close()

	reopened, err := NewStoreWithPersistence(10, path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	if got := reopened.Count(); got != 1 {
		t.Fatalf("expected exactly 1 record after reload, got %d", got)
	}
}
