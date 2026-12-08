package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/hibiken/asynq"

	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/task"
)

// --- fakes -----------------------------------------------------------------

type fakeStore struct {
	mu       sync.Mutex
	records  map[string]*model.TaskRecord
	running  map[uint64]bool
	nextID   uint64
	execMark map[string]int // transition calls per id
}

func newFakeStore() *fakeStore {
	return &fakeStore{
		records:  map[string]*model.TaskRecord{},
		running:  map[uint64]bool{},
		nextID:   1,
		execMark: map[string]int{},
	}
}

func (s *fakeStore) seed(requestID, state string) *model.TaskRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &model.TaskRecord{ID: s.nextID, RequestID: requestID, Name: "n", State: state}
	s.nextID++
	s.records[requestID] = r
	return r
}

func (s *fakeStore) GetByRequestID(_ context.Context, requestID string) (*model.TaskRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[requestID]
	if !ok {
		return nil, repository.ErrTaskNotFound
	}
	copy := *r
	return &copy, nil
}

func (s *fakeStore) MarkRunning(_ context.Context, id uint64, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execMark["running"]++
	if s.running[id] {
		return repository.ErrStateTransitionConflict
	}
	for _, r := range s.records {
		if r.ID == id {
			if r.State != model.TaskStateQueued {
				return repository.ErrStateTransitionConflict
			}
			r.State = model.TaskStateRunning
			s.running[id] = true
			return nil
		}
	}
	return repository.ErrStateTransitionConflict
}

func (s *fakeStore) MarkSucceeded(_ context.Context, id uint64, result string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execMark["succeeded"]++
	for _, r := range s.records {
		if r.ID == id {
			r.State = model.TaskStateSucceeded
			r.Result = result
			return nil
		}
	}
	return repository.ErrStateTransitionConflict
}

func (s *fakeStore) MarkFailed(_ context.Context, id uint64, reason string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.execMark["failed"]++
	for _, r := range s.records {
		if r.ID == id {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
			return nil
		}
	}
	return repository.ErrStateTransitionConflict
}

func (s *fakeStore) FailAllNonTerminal(_ context.Context, reason string, _ time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.records {
		if r.State == model.TaskStateQueued || r.State == model.TaskStateRunning {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
			n++
		}
	}
	return n, nil
}

func (s *fakeStore) FailRunning(_ context.Context, reason string, _ time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var n int64
	for _, r := range s.records {
		if r.State == model.TaskStateRunning {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
			n++
		}
	}
	return n, nil
}

func (s *fakeStore) state(requestID string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.records[requestID].State
}

type countingExecutor struct {
	mu    sync.Mutex
	calls int
	err   error
}

func (e *countingExecutor) Execute(_ context.Context, _ string) (string, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	if e.err != nil {
		return "", e.err
	}
	return "ok", nil
}

func (e *countingExecutor) callCount() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func keyedTask(t *testing.T, requestID string) *asynq.Task {
	t.Helper()
	tk, err := task.NewExampleTask("n", task.WithRequestID(requestID))
	if err != nil {
		t.Fatalf("NewExampleTask: %v", err)
	}
	return tk
}

func TestHandleAnonymousTaskRunsWithoutStore(t *testing.T) {
	exec := &countingExecutor{}
	deps := &Deps{Executor: exec}

	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "")); err != nil {
		t.Fatalf("HandleExampleTask: %v", err)
	}
	if exec.callCount() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.callCount())
	}
}

func TestHandleKeyedTaskDrivesStateToSucceeded(t *testing.T) {
	store := newFakeStore()
	store.seed("key-1", model.TaskStateQueued)
	exec := &countingExecutor{}
	deps := &Deps{Records: store, Executor: exec}

	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "key-1")); err != nil {
		t.Fatalf("HandleExampleTask: %v", err)
	}
	if exec.callCount() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.callCount())
	}
	if got := store.state("key-1"); got != model.TaskStateSucceeded {
		t.Fatalf("state = %q, want succeeded", got)
	}
	if got := store.records["key-1"].Result; got != "ok" {
		t.Fatalf("result = %q, want ok", got)
	}
}

func TestHandleDuplicateDeliveryRunsExecutorOnce(t *testing.T) {
	store := newFakeStore()
	store.seed("key-2", model.TaskStateQueued)
	exec := &countingExecutor{}
	deps := &Deps{Records: store, Executor: exec}

	// First delivery runs to success.
	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "key-2")); err != nil {
		t.Fatalf("first delivery: %v", err)
	}
	// Redelivered task (at-least-once) must not execute again.
	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "key-2")); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if exec.callCount() != 1 {
		t.Fatalf("executor calls = %d, want exactly 1 across redelivery", exec.callCount())
	}
	if got := store.state("key-2"); got != model.TaskStateSucceeded {
		t.Fatalf("state = %q, want succeeded", got)
	}
}

func TestHandleConcurrentTransitionConflictSkipsExecution(t *testing.T) {
	store := newFakeStore()
	r := store.seed("key-3", model.TaskStateQueued)
	exec := &countingExecutor{}
	deps := &Deps{Records: store, Executor: exec}

	// Simulate another worker winning queued -> running first.
	store.running[r.ID] = true
	store.records["key-3"].State = model.TaskStateRunning

	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "key-3")); err != nil {
		t.Fatalf("HandleExampleTask: %v", err)
	}
	if exec.callCount() != 0 {
		t.Fatalf("executor calls = %d, want 0 after losing transition race", exec.callCount())
	}
}

func TestHandleExecutorFailureMarksFailedAndReturnsNil(t *testing.T) {
	store := newFakeStore()
	store.seed("key-4", model.TaskStateQueued)
	exec := &countingExecutor{err: errors.New("boom")}
	deps := &Deps{Records: store, Executor: exec}

	// Returning nil tells asynq not to retry, preserving exactly-once.
	if err := deps.HandleExampleTask(context.Background(), keyedTask(t, "key-4")); err != nil {
		t.Fatalf("HandleExampleTask should swallow executor failure, got %v", err)
	}
	if exec.callCount() != 1 {
		t.Fatalf("executor calls = %d, want 1", exec.callCount())
	}
	if got := store.state("key-4"); got != model.TaskStateFailed {
		t.Fatalf("state = %q, want failed", got)
	}
	if got := store.records["key-4"].ErrorReason; got != "boom" {
		t.Fatalf("error reason = %q, want boom", got)
	}
}

func TestHandleMissingRecordReturnsError(t *testing.T) {
	deps := &Deps{Records: newFakeStore(), Executor: &countingExecutor{}}
	err := deps.HandleExampleTask(context.Background(), keyedTask(t, "missing"))
	if err == nil {
		t.Fatal("expected error for missing record")
	}
}

func TestHandleInvalidPayloadReturnsError(t *testing.T) {
	deps := &Deps{Records: newFakeStore()}
	tk := asynq.NewTask(task.TypeExampleTask, []byte("{not json"))
	if err := deps.HandleExampleTask(context.Background(), tk); err == nil {
		t.Fatal("expected payload error")
	}
}

func TestHandleKeyedTaskWithoutStoreReturnsError(t *testing.T) {
	payload, _ := json.Marshal(task.ExamplePayload{Name: "n", RequestID: "orphan"})
	tk := asynq.NewTask(task.TypeExampleTask, payload)
	deps := &Deps{}
	if err := deps.HandleExampleTask(context.Background(), tk); err == nil {
		t.Fatal("expected error when record store is unconfigured")
	}
}
