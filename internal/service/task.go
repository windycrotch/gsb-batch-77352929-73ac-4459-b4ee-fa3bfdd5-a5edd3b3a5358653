package service

import (
	"context"
	"errors"
	"time"

	"github.com/hibiken/asynq"
	"go.uber.org/zap"

	"github.com/arixbit/ginblade/internal/errcode"
	"github.com/arixbit/ginblade/internal/idempotency"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/task"
	applog "github.com/arixbit/ginblade/pkg/log"
)

// TaskStore is the persistence boundary for idempotent task records.
type TaskStore interface {
	Create(ctx context.Context, record *model.TaskRecord) error
	GetByRequestID(ctx context.Context, requestID string) (*model.TaskRecord, error)
	MarkFailed(ctx context.Context, id uint64, reason string, at time.Time) error
}

// ReadinessGate rejects new submissions once shutdown begins.
type ReadinessGate interface {
	Accept() bool
}

// TaskService implements retry-safe idempotent task submission and lookup.
type TaskService struct {
	store TaskStore
	queue ExampleQueue
	gate  ReadinessGate
	ttl   time.Duration
	now   func() time.Time
}

// NewTaskService wires a TaskService. The clock is injectable for expiry tests.
func NewTaskService(store TaskStore, queue ExampleQueue, gate ReadinessGate, ttl time.Duration) *TaskService {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	return &TaskService{
		store: store,
		queue: queue,
		gate:  gate,
		ttl:   ttl,
		now:   time.Now,
	}
}

// SubmitTaskReq is the request body for idempotent task submission.
type SubmitTaskReq struct {
	Name      string `json:"name" binding:"required"`
	RequestID string `json:"request_id"`
}

// TaskView is the queryable projection of a task record.
type TaskView struct {
	RequestID   string     `json:"request_id,omitempty"`
	Name        string     `json:"name"`
	State       string     `json:"state"`
	Result      string     `json:"result,omitempty"`
	ErrorReason string     `json:"error_reason,omitempty"`
	ExpiresAt   *time.Time `json:"expires_at,omitempty"`
	CreatedAt   time.Time  `json:"created_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
}

// SubmitTaskRes is returned for a submission. Replayed requests return
// Replayed=true with the same view the first request produced.
type SubmitTaskRes struct {
	Replayed bool      `json:"replayed"`
	Task     *TaskView `json:"task"`
}

// SubmitTask accepts an async task with optional idempotency semantics.
//
//   - Without a request ID the task is enqueued as an ordinary, anonymous task.
//   - With a request ID, the first submission creates one record and enqueues
//     exactly one execution. Concurrent or retried submissions with the same
//     valid ID return the existing record without creating another execution.
//   - Malformed or expired IDs produce recognizable business errors, never 500.
func (s *TaskService) SubmitTask(ctx context.Context, req *SubmitTaskReq) (*SubmitTaskRes, error) {
	if s.gate != nil && !s.gate.Accept() {
		return nil, errcode.ServiceUnavailable
	}
	if s.queue == nil || !s.queue.Available() {
		return nil, errcode.QueueUnavailable
	}

	key := idempotency.Normalize(req.RequestID)
	if key == "" {
		return s.submitAnonymous(ctx, req.Name)
	}
	if err := idempotency.Validate(key); err != nil {
		return nil, mapKeyError(err)
	}
	return s.submitIdempotent(ctx, key, req.Name)
}

func (s *TaskService) submitAnonymous(ctx context.Context, name string) (*SubmitTaskRes, error) {
	t, err := task.NewExampleTask(name, task.WithTraceID(applog.TraceIDFrom(ctx)))
	if err != nil {
		applog.FromContext(ctx).Error("failed to create anonymous task", zap.Error(err))
		return nil, errcode.QueueError
	}
	if _, err := s.queue.Enqueue(ctx, t); err != nil {
		applog.FromContext(ctx).Error("failed to enqueue anonymous task", zap.Error(err))
		return nil, errcode.QueueError
	}
	// Anonymous tasks have no durable record, so only the ephemeral queued
	// status is reported (no zero-valued timestamps or empty request id).
	return &SubmitTaskRes{Task: &TaskView{Name: name, State: model.TaskStateQueued}}, nil
}

func (s *TaskService) submitIdempotent(ctx context.Context, key, name string) (*SubmitTaskRes, error) {
	// Fast path: the key was already seen. This serves the vast majority of
	// retried requests with a single indexed read and no write contention.
	if existing, err := s.store.GetByRequestID(ctx, key); err == nil {
		if !existing.ExpiresAt.IsZero() && s.now().After(existing.ExpiresAt) {
			return nil, errcode.IdempotencyKeyExpired
		}
		return &SubmitTaskRes{Replayed: true, Task: toTaskView(existing)}, nil
	} else if !errors.Is(err, repository.ErrTaskNotFound) {
		applog.FromContext(ctx).Error("failed to look up task record", zap.Error(err))
		return nil, errcode.DatabaseError
	}

	now := s.now()
	record := &model.TaskRecord{
		RequestID: key,
		Name:      name,
		State:     model.TaskStateQueued,
		ExpiresAt: now.Add(s.ttl),
	}

	// The partial unique index makes this insert the serialization point:
	// exactly one of N concurrent identical submissions wins.
	err := s.store.Create(ctx, record)
	if err != nil {
		if errors.Is(err, repository.ErrDuplicateRequestID) {
			existing, getErr := s.store.GetByRequestID(ctx, key)
			if getErr != nil {
				applog.FromContext(ctx).Error("failed to reload conflicting task record", zap.Error(getErr))
				return nil, errcode.DatabaseError
			}
			if !existing.ExpiresAt.IsZero() && s.now().After(existing.ExpiresAt) {
				return nil, errcode.IdempotencyKeyExpired
			}
			return &SubmitTaskRes{Replayed: true, Task: toTaskView(existing)}, nil
		}
		applog.FromContext(ctx).Error("failed to create task record", zap.Error(err))
		return nil, errcode.DatabaseError
	}

	// Record committed: this request owns the single execution. Enqueue with a
	// deterministic asynq TaskID as a second dedup layer. If enqueue fails after
	// the record exists, mark the record failed rather than leave it queued.
	t, err := task.NewExampleTask(
		name,
		task.WithRequestID(key),
		task.WithTraceID(applog.TraceIDFrom(ctx)),
	)
	if err != nil {
		s.failRecord(ctx, record.ID, "failed to build task payload: "+err.Error())
		return nil, errcode.QueueError
	}
	if _, err := s.queue.Enqueue(ctx, t, asynq.TaskID(queueTaskID(key))); err != nil {
		if errors.Is(err, asynq.ErrTaskIDConflict) {
			// Another delivery already exists; the record still represents the
			// single logical task, so surface it as a replay.
			existing, getErr := s.store.GetByRequestID(ctx, key)
			if getErr == nil {
				return &SubmitTaskRes{Replayed: true, Task: toTaskView(existing)}, nil
			}
		}
		applog.FromContext(ctx).Error("failed to enqueue idempotent task", zap.Error(err))
		s.failRecord(ctx, record.ID, "failed to enqueue task: "+err.Error())
		return nil, errcode.QueueError
	}

	return &SubmitTaskRes{Replayed: false, Task: toTaskView(record)}, nil
}

// GetTask returns the current state and final result of a keyed task.
func (s *TaskService) GetTask(ctx context.Context, requestID string) (*TaskView, error) {
	key := idempotency.Normalize(requestID)
	if key == "" {
		return nil, errcode.IdempotencyKeyMissing
	}
	if err := idempotency.Validate(key); err != nil {
		return nil, mapKeyError(err)
	}

	record, err := s.store.GetByRequestID(ctx, key)
	if err != nil {
		if errors.Is(err, repository.ErrTaskNotFound) {
			return nil, errcode.TaskNotFound
		}
		applog.FromContext(ctx).Error("failed to get task record", zap.Error(err))
		return nil, errcode.DatabaseError
	}
	// A key outside its validity window is an expired idempotency key even if
	// the historical row is still retained, so callers get a recognizable
	// business error rather than a stale success.
	if !record.ExpiresAt.IsZero() && s.now().After(record.ExpiresAt) {
		return nil, errcode.IdempotencyKeyExpired
	}
	return toTaskView(record), nil
}

// failRecord best-effort transitions a record to failed after an enqueue
// failure. Failures here are logged but never mask the original error.
func (s *TaskService) failRecord(ctx context.Context, id uint64, reason string) {
	if err := s.store.MarkFailed(ctx, id, reason, s.now()); err != nil {
		applog.FromContext(ctx).Warn("failed to mark task record failed",
			zap.Uint64("task_record_id", id), zap.Error(err))
	}
}

func mapKeyError(err error) error {
	switch {
	case errors.Is(err, idempotency.ErrKeyEmpty):
		return errcode.IdempotencyKeyMissing
	case errors.Is(err, idempotency.ErrKeyTooLong), errors.Is(err, idempotency.ErrKeyInvalid):
		return errcode.IdempotencyKeyInvalid
	default:
		return errcode.IdempotencyKeyInvalid
	}
}

func toTaskView(r *model.TaskRecord) *TaskView {
	view := &TaskView{
		RequestID:   r.RequestID,
		Name:        r.Name,
		State:       r.State,
		Result:      r.Result,
		ErrorReason: r.ErrorReason,
		CreatedAt:   r.CreatedAt,
		UpdatedAt:   r.UpdatedAt,
	}
	if !r.ExpiresAt.IsZero() {
		expires := r.ExpiresAt
		view.ExpiresAt = &expires
	}
	return view
}

// queueTaskID prefixes the request ID so the asynq TaskID namespace stays
// distinct from any other producer using the same Redis instance.
func queueTaskID(requestID string) string {
	return "idem:" + requestID
}

// Compile-time guard ensuring the concrete repository satisfies TaskStore.
var _ TaskStore = (*repository.TaskRecordRepository)(nil)
