package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/hibiken/asynq"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
	"gorm.io/gorm"

	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/task"
	"github.com/arixbit/ginblade/internal/taskqueue"
	"github.com/arixbit/ginblade/pkg/cache"
	applog "github.com/arixbit/ginblade/pkg/log"
)

// ShutdownFailureReason is recorded on tasks abandoned when the graceful
// shutdown window is exhausted.
const ShutdownFailureReason = "shutdown: task did not complete within the graceful shutdown window"

// TaskRecordStore is the persistence boundary the worker uses to drive task
// state transitions. *repository.TaskRecordRepository satisfies it.
type TaskRecordStore interface {
	GetByRequestID(ctx context.Context, requestID string) (*model.TaskRecord, error)
	MarkRunning(ctx context.Context, id uint64, startedAt time.Time) error
	MarkSucceeded(ctx context.Context, id uint64, result string, finishedAt time.Time) error
	MarkFailed(ctx context.Context, id uint64, reason string, finishedAt time.Time) error
	FailAllNonTerminal(ctx context.Context, reason string, at time.Time) (int64, error)
	FailRunning(ctx context.Context, reason string, at time.Time) (int64, error)
}

// TaskExecutor runs the business work of one task. Implementations must honor
// context cancellation so in-flight work can be bounded by shutdown.
type TaskExecutor interface {
	Execute(ctx context.Context, name string) (result string, err error)
}

// Deps collects shared dependencies for async task handlers.
type Deps struct {
	DB       *gorm.DB
	Cache    *cache.Client
	RDB      *redis.Client
	Queue    *taskqueue.Queue
	Records  TaskRecordStore
	Executor TaskExecutor
	Now      func() time.Time
}

func (d *Deps) now() time.Time {
	if d != nil && d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

func (d *Deps) executor() TaskExecutor {
	if d != nil && d.Executor != nil {
		return d.Executor
	}
	return ExampleExecutor{}
}

// ExampleExecutor is the default business executor. It performs the example
// work unit and returns a deterministic result string.
type ExampleExecutor struct{}

// Execute runs the example work.
func (ExampleExecutor) Execute(ctx context.Context, name string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	applog.FromContext(ctx).Info("example task business work executed", zap.String("name", name))
	return fmt.Sprintf("processed:%s", name), nil
}

// HandleExampleTask processes the example async task and drives its durable
// TaskRecord through the one-way state machine. Exactly-once execution is
// guaranteed by the conditional queued -> running transition: only the
// delivery that wins that transition runs the executor.
func (d *Deps) HandleExampleTask(ctx context.Context, t *asynq.Task) error {
	var p task.ExamplePayload
	if err := json.Unmarshal(t.Payload(), &p); err != nil {
		return fmt.Errorf("unmarshal example payload: %w", err)
	}

	log := applog.FromContext(ctx).With(zap.String("name", p.Name))

	// Anonymous task (no idempotency key): no durable record to drive.
	if p.RequestID == "" {
		if d == nil {
			return fmt.Errorf("worker: deps are not configured")
		}
		if _, err := d.executor().Execute(ctx, p.Name); err != nil {
			log.Error("anonymous example task failed", zap.Error(err))
			return err
		}
		log.Info("anonymous example task executed")
		return nil
	}

	if d == nil || d.Records == nil {
		return fmt.Errorf("worker: task record store is not configured")
	}

	dbCtx, cancel := detachedContext(ctx)
	defer cancel()

	record, err := d.Records.GetByRequestID(dbCtx, p.RequestID)
	if err != nil {
		return fmt.Errorf("load task record %q: %w", p.RequestID, err)
	}

	// Terminal records never re-execute (covers at-least-once redelivery).
	if model.IsTerminalState(record.State) {
		log.Warn("skipping execution for terminal task record",
			zap.String("request_id", p.RequestID), zap.String("state", record.State))
		return nil
	}

	// Single serialization point: only a queued record can become running.
	if err := d.Records.MarkRunning(dbCtx, record.ID, d.now()); err != nil {
		if err == repository.ErrStateTransitionConflict {
			log.Warn("lost the running transition race; skipping duplicate execution",
				zap.String("request_id", p.RequestID))
			return nil
		}
		return fmt.Errorf("mark task running %q: %w", p.RequestID, err)
	}

	result, execErr := d.executor().Execute(ctx, p.Name)
	finishedAt := d.now()

	if execErr != nil {
		reason := execErr.Error()
		if markErr := d.Records.MarkFailed(dbCtx, record.ID, reason, finishedAt); markErr != nil {
			log.Error("failed to mark task record failed",
				zap.String("request_id", p.RequestID), zap.Error(markErr))
		}
		log.Error("example task failed", zap.String("request_id", p.RequestID), zap.Error(execErr))
		// Return nil so asynq does not retry: the failure is durably recorded
		// and a retry would violate exactly-once execution.
		return nil
	}

	if err := d.Records.MarkSucceeded(dbCtx, record.ID, result, finishedAt); err != nil {
		return fmt.Errorf("mark task succeeded %q: %w", p.RequestID, err)
	}
	log.Info("example task executed",
		zap.String("request_id", p.RequestID), zap.String("result", result))
	return nil
}

// RegisterHandlers registers all async task handlers on mux.
func RegisterHandlers(mux *asynq.ServeMux, deps *Deps) {
	if mux == nil {
		return
	}
	registerTraceMiddleware(mux)
	if deps == nil {
		deps = &Deps{}
	}
	mux.HandleFunc(task.TypeExampleTask, deps.HandleExampleTask)
}
