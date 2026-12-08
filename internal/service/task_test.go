package service

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hibiken/asynq"
	"go.uber.org/zap"

	"github.com/arixbit/ginblade/internal/errcode"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	applog "github.com/arixbit/ginblade/pkg/log"
)

func init() {
	applog.SetLogger(zap.NewNop())
}

// --- mocks -----------------------------------------------------------------

type fakeTaskStore struct {
	mu         sync.Mutex
	records    map[string]*model.TaskRecord
	nextID     uint64
	createErr  error
	markFailed []failedCall
}

type failedCall struct {
	id     uint64
	reason string
}

func newFakeTaskStore() *fakeTaskStore {
	return &fakeTaskStore{records: map[string]*model.TaskRecord{}, nextID: 1}
}

func (s *fakeTaskStore) Create(_ context.Context, record *model.TaskRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.createErr != nil {
		return s.createErr
	}
	if _, exists := s.records[record.RequestID]; exists {
		return repository.ErrDuplicateRequestID
	}
	record.ID = s.nextID
	s.nextID++
	copy := *record
	s.records[record.RequestID] = &copy
	return nil
}

func (s *fakeTaskStore) GetByRequestID(_ context.Context, requestID string) (*model.TaskRecord, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r, ok := s.records[requestID]
	if !ok {
		return nil, repository.ErrTaskNotFound
	}
	copy := *r
	return &copy, nil
}

func (s *fakeTaskStore) MarkFailed(_ context.Context, id uint64, reason string, _ time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.markFailed = append(s.markFailed, failedCall{id: id, reason: reason})
	for _, r := range s.records {
		if r.ID == id {
			r.State = model.TaskStateFailed
			r.ErrorReason = reason
		}
	}
	return nil
}

type fakeQueue struct {
	available  bool
	enqueueErr error
	mu         sync.Mutex
	enqueued   []string
}

func (q *fakeQueue) Available() bool { return q.available }

func (q *fakeQueue) Enqueue(_ context.Context, t *asynq.Task, opts ...asynq.Option) (*asynq.TaskInfo, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.enqueueErr != nil {
		return nil, q.enqueueErr
	}
	q.enqueued = append(q.enqueued, t.Type())
	return &asynq.TaskInfo{}, nil
}

func (q *fakeQueue) count() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.enqueued)
}

func newTaskService(store TaskStore, q ExampleQueue, gate ReadinessGate) *TaskService {
	return NewTaskService(store, q, gate, time.Hour)
}

// --- tests -----------------------------------------------------------------

func TestSubmitAnonymousEnqueuesWithoutRecord(t *testing.T) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())

	res, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n"})
	if err != nil {
		t.Fatalf("SubmitTask: %v", err)
	}
	if res.Replayed {
		t.Fatal("anonymous submission must not be marked replayed")
	}
	if q.count() != 1 {
		t.Fatalf("enqueue count = %d, want 1", q.count())
	}
	if len(store.records) != 0 {
		t.Fatalf("anonymous task created %d records, want 0", len(store.records))
	}
}

func TestSubmitIdempotentFirstAndReplay(t *testing.T) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())

	first, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "  key-1  "})
	if err != nil {
		t.Fatalf("first submit: %v", err)
	}
	if first.Replayed {
		t.Fatal("first submit must not be replayed")
	}
	if first.Task.RequestID != "key-1" {
		t.Fatalf("request id = %q, want key-1", first.Task.RequestID)
	}
	if first.Task.State != model.TaskStateQueued {
		t.Fatalf("state = %q, want queued", first.Task.State)
	}

	second, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "key-1"})
	if err != nil {
		t.Fatalf("replay submit: %v", err)
	}
	if !second.Replayed {
		t.Fatal("replay must be marked replayed")
	}
	if second.Task.RequestID != "key-1" {
		t.Fatalf("replay returned different request id %q", second.Task.RequestID)
	}
	if q.count() != 1 {
		t.Fatalf("enqueue count = %d, want exactly 1", q.count())
	}
	if len(store.records) != 1 {
		t.Fatalf("record count = %d, want 1", len(store.records))
	}
}

func TestSubmitConcurrentDuplicateEnqueuesOnce(t *testing.T) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())

	const n = 200
	var wg sync.WaitGroup
	var replayed, failures int64
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "hot-key"})
			if err != nil {
				atomic.AddInt64(&failures, 1)
				return
			}
			if res.Replayed {
				atomic.AddInt64(&replayed, 1)
			}
		}()
	}
	wg.Wait()

	if failures != 0 {
		t.Fatalf("got %d submission failures", failures)
	}
	if replayed != n-1 {
		t.Fatalf("replayed = %d, want %d", replayed, n-1)
	}
	if q.count() != 1 {
		t.Fatalf("enqueue count = %d, want exactly 1 under %d concurrent duplicates", q.count(), n)
	}
	if len(store.records) != 1 {
		t.Fatalf("record count = %d, want 1", len(store.records))
	}
}

func TestSubmitRejectsWhenGateClosed(t *testing.T) {
	gate := lifecycle.NewGate()
	gate.Shutdown()
	svc := newTaskService(newFakeTaskStore(), &fakeQueue{available: true}, gate)

	_, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "key-1"})
	if !isErrCode(err, errcode.ServiceUnavailable) {
		t.Fatalf("err = %v, want SERVICE_UNAVAILABLE", err)
	}
}

func TestSubmitQueueUnavailable(t *testing.T) {
	svc := newTaskService(newFakeTaskStore(), &fakeQueue{available: false}, lifecycle.NewGate())

	_, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "key-1"})
	if !isErrCode(err, errcode.QueueUnavailable) {
		t.Fatalf("err = %v, want QUEUE_UNAVAILABLE", err)
	}
}

func TestSubmitInvalidKeyFormats(t *testing.T) {
	svc := newTaskService(newFakeTaskStore(), &fakeQueue{available: true}, lifecycle.NewGate())

	cases := map[string]errcode.Error{
		"bad space": errcode.IdempotencyKeyInvalid,
		"-dash":     errcode.IdempotencyKeyInvalid,
		"slash/x":   errcode.IdempotencyKeyInvalid,
	}
	for key, want := range cases {
		_, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: key})
		if !isErrCode(err, want) {
			t.Errorf("key %q: err = %v, want %s", key, err, want.Reason())
		}
	}
}

func TestSubmitExpiredKey(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := newFakeTaskStore()
	svc := newTaskService(store, &fakeQueue{available: true}, lifecycle.NewGate())
	svc.now = func() time.Time { return base }

	if _, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "old-key"}); err != nil {
		t.Fatalf("first submit: %v", err)
	}

	svc.now = func() time.Time { return base.Add(2 * time.Hour) }
	_, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "old-key"})
	if !isErrCode(err, errcode.IdempotencyKeyExpired) {
		t.Fatalf("err = %v, want IDEMPOTENCY_KEY_EXPIRED", err)
	}
}

func TestSubmitEnqueueFailureMarksRecordFailed(t *testing.T) {
	store := newFakeTaskStore()
	svc := newTaskService(store, &fakeQueue{available: true, enqueueErr: errors.New("redis down")}, lifecycle.NewGate())

	_, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "key-x"})
	if !isErrCode(err, errcode.QueueError) {
		t.Fatalf("err = %v, want QUEUE_ERROR", err)
	}
	if len(store.markFailed) != 1 {
		t.Fatalf("MarkFailed calls = %d, want 1", len(store.markFailed))
	}
	if got := store.records["key-x"].State; got != model.TaskStateFailed {
		t.Fatalf("record state = %q, want failed", got)
	}
}

func TestGetTaskFound(t *testing.T) {
	store := newFakeTaskStore()
	q := &fakeQueue{available: true}
	svc := newTaskService(store, q, lifecycle.NewGate())
	if _, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "key-7"}); err != nil {
		t.Fatalf("submit: %v", err)
	}

	view, err := svc.GetTask(context.Background(), "key-7")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if view.State != model.TaskStateQueued || view.RequestID != "key-7" {
		t.Fatalf("unexpected view: %+v", view)
	}
}

func TestGetTaskNeverSubmitted(t *testing.T) {
	svc := newTaskService(newFakeTaskStore(), &fakeQueue{available: true}, lifecycle.NewGate())

	_, err := svc.GetTask(context.Background(), "never-seen")
	if !isErrCode(err, errcode.TaskNotFound) {
		t.Fatalf("err = %v, want TASK_NOT_FOUND", err)
	}
}

func TestGetTaskInvalidAndMissingKey(t *testing.T) {
	svc := newTaskService(newFakeTaskStore(), &fakeQueue{available: true}, lifecycle.NewGate())

	if _, err := svc.GetTask(context.Background(), "  "); !isErrCode(err, errcode.IdempotencyKeyMissing) {
		t.Fatalf("blank key err = %v, want IDEMPOTENCY_KEY_MISSING", err)
	}
	if _, err := svc.GetTask(context.Background(), "bad key"); !isErrCode(err, errcode.IdempotencyKeyInvalid) {
		t.Fatalf("illegal key err = %v, want IDEMPOTENCY_KEY_INVALID", err)
	}
}

func TestGetTaskExpiredKeyReturnsBusinessError(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	store := newFakeTaskStore()
	svc := newTaskService(store, &fakeQueue{available: true}, lifecycle.NewGate())
	svc.now = func() time.Time { return base }

	if _, err := svc.SubmitTask(context.Background(), &SubmitTaskReq{Name: "n", RequestID: "exp-key"}); err != nil {
		t.Fatalf("submit: %v", err)
	}

	svc.now = func() time.Time { return base.Add(2 * time.Hour) }
	if _, err := svc.GetTask(context.Background(), "exp-key"); !isErrCode(err, errcode.IdempotencyKeyExpired) {
		t.Fatalf("expired lookup err = %v, want IDEMPOTENCY_KEY_EXPIRED", err)
	}
}

func isErrCode(err error, want errcode.Error) bool {
	var ec errcode.Error
	return errors.As(err, &ec) && ec.Code() == want.Code()
}
