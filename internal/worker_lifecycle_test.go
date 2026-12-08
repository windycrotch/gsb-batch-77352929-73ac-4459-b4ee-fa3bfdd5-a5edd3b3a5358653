package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/worker"
)

// lifecycleStore is a minimal TaskRecordStore for shutdown/recovery tests.
type lifecycleStore struct {
	mu      sync.Mutex
	records []*model.TaskRecord
}

func (s *lifecycleStore) add(state string) *model.TaskRecord {
	r := &model.TaskRecord{ID: uint64(len(s.records) + 1), RequestID: "k", State: state}
	s.records = append(s.records, r)
	return r
}

func (s *lifecycleStore) GetByRequestID(_ context.Context, _ string) (*model.TaskRecord, error) {
	return nil, nil
}

func (s *lifecycleStore) MarkRunning(_ context.Context, _ uint64, _ time.Time) error { return nil }
func (s *lifecycleStore) MarkSucceeded(_ context.Context, _ uint64, _ string, _ time.Time) error {
	return nil
}
func (s *lifecycleStore) MarkFailed(_ context.Context, _ uint64, _ string, _ time.Time) error {
	return nil
}

func (s *lifecycleStore) FailAllNonTerminal(_ context.Context, reason string, at time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.records {
		if r.State == model.TaskStateQueued || r.State == model.TaskStateRunning {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
			r.FinishedAt = &at
			n++
		}
	}
	return n, nil
}

func (s *lifecycleStore) FailRunning(_ context.Context, reason string, at time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.records {
		if r.State == model.TaskStateRunning {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
			r.FinishedAt = &at
			n++
		}
	}
	return n, nil
}

func (s *lifecycleStore) states() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]string, len(s.records))
	for i, r := range s.records {
		out[i] = r.State
	}
	return out
}

func newLifecycleWorker(store worker.TaskRecordStore) *Worker {
	return &Worker{
		records:         store,
		shutdownTimeout: time.Second,
		now:             time.Now,
	}
}

func TestSweepNonTerminalFailsQueuedAndRunning(t *testing.T) {
	store := &lifecycleStore{}
	store.add(model.TaskStateQueued)
	store.add(model.TaskStateRunning)
	store.add(model.TaskStateSucceeded)
	store.add(model.TaskStateFailed)
	w := newLifecycleWorker(store)

	w.sweepNonTerminal()

	got := store.states()
	want := []string{
		model.TaskStateFailed,
		model.TaskStateFailed,
		model.TaskStateSucceeded, // terminal untouched
		model.TaskStateFailed,    // already terminal, untouched
	}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("states = %v, want %v", got, want)
		}
	}
	for i, r := range store.records {
		if i < 2 && r.ErrorReason != worker.ShutdownFailureReason {
			t.Fatalf("newly failed record %d must carry the shutdown reason, got %q", i, r.ErrorReason)
		}
	}
}

func TestSweepNonTerminalWithoutStoreNoPanic(t *testing.T) {
	w := newLifecycleWorker(nil)
	w.sweepNonTerminal() // must not panic
}

func TestRecoverInterruptedFailsStaleRunning(t *testing.T) {
	store := &lifecycleStore{}
	store.add(model.TaskStateRunning)
	store.add(model.TaskStateQueued)
	store.add(model.TaskStateSucceeded)
	w := newLifecycleWorker(store)

	w.recoverInterrupted(context.Background())

	got := store.states()
	want := []string{model.TaskStateFailed, model.TaskStateQueued, model.TaskStateSucceeded}
	for i := range got {
		if got[i] != want[i] {
			t.Fatalf("states = %v, want %v", got, want)
		}
	}
}

func TestDefaultShutdownWindowIsTenSeconds(t *testing.T) {
	if defaultShutdownWindow != 10*time.Second {
		t.Fatalf("defaultShutdownWindow = %v, want 10s", defaultShutdownWindow)
	}
}
