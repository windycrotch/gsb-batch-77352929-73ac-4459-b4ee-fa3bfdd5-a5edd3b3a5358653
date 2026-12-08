package app

import (
	"context"
	"fmt"
	"time"

	"github.com/hibiken/asynq"
	"go.uber.org/zap"

	"github.com/arixbit/ginblade/internal/bootstrap"
	"github.com/arixbit/ginblade/internal/worker"
	applog "github.com/arixbit/ginblade/pkg/log"
)

// defaultShutdownWindow matches the required 10s graceful window.
const defaultShutdownWindow = 10 * time.Second

// Worker owns the async task runtime created from application dependencies.
type Worker struct {
	server          *asynq.Server
	mux             *asynq.ServeMux
	records         worker.TaskRecordStore
	shutdownTimeout time.Duration
	now             func() time.Time
}

// newWorkerWithServer assembles a Worker around a caller-supplied asynq server
// and handler mux. It exists for tests that need a short shutdown window and a
// custom executor; production wiring uses NewWorker.
func newWorkerWithServer(server *asynq.Server, mux *asynq.ServeMux, records worker.TaskRecordStore, shutdownTimeout time.Duration) *Worker {
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownWindow
	}
	return &Worker{
		server:          server,
		mux:             mux,
		records:         records,
		shutdownTimeout: shutdownTimeout,
		now:             time.Now,
	}
}

// NewWorkerForTest exposes newWorkerWithServer to external integration tests
// that need to drive the bounded shutdown sequence against a real asynq server.
func NewWorkerForTest(server *asynq.Server, mux *asynq.ServeMux, records worker.TaskRecordStore, shutdownTimeout time.Duration) *Worker {
	return newWorkerWithServer(server, mux, records, shutdownTimeout)
}

// NewWorker wires async task handlers and the worker runtime.
func NewWorker(reg *bootstrap.Registry) (*Worker, error) {
	if err := validateWorkerRegistry(reg); err != nil {
		return nil, err
	}

	deps := buildWorkerDeps(reg)
	mux := asynq.NewServeMux()
	worker.RegisterHandlers(mux, deps)

	shutdownTimeout := reg.Cfg.Task.ShutdownTimeout
	if shutdownTimeout <= 0 {
		shutdownTimeout = defaultShutdownWindow
	}

	return &Worker{
		server:          worker.NewServer(worker.NewRedisOpt(reg.Cfg.Redis.Addr, reg.Cfg.Redis.Password, reg.Cfg.Redis.QueueDB)),
		mux:             mux,
		records:         deps.Records,
		shutdownTimeout: shutdownTimeout,
		now:             time.Now,
	}, nil
}

// Run starts the task server until the context is canceled. On cancellation it
// gives in-flight tasks up to the configured shutdown window, then forcibly
// stops the server and marks every still non-terminal record as failed so no
// accepted task is ever silently lost.
func (w *Worker) Run(ctx context.Context) error {
	if w == nil || w.server == nil || w.mux == nil {
		return errNilWorker
	}
	if ctx == nil {
		ctx = context.Background()
	}

	w.recoverInterrupted(ctx)

	runErr := make(chan error, 1)
	go func() {
		runErr <- w.server.Run(w.mux)
	}()

	select {
	case err := <-runErr:
		if err != nil {
			return fmt.Errorf("run worker server: %w", err)
		}
		return nil
	case <-ctx.Done():
	}

	w.drainAndSweep()

	// Surface an unexpected server exit after the sweep, but a clean
	// Shutdown/Stop sequence returns nil.
	select {
	case err := <-runErr:
		if err != nil {
			return fmt.Errorf("run worker server: %w", err)
		}
	default:
	}
	return nil
}

// drainAndSweep performs the bounded graceful-shutdown sequence.
func (w *Worker) drainAndSweep() {
	log := applog.L()
	log.Info("worker shutdown started: stopping intake and waiting for in-flight tasks",
		zap.Duration("window", w.shutdownTimeout))

	stopped := make(chan struct{})
	go func() {
		w.server.Shutdown()
		close(stopped)
	}()

	timer := time.NewTimer(w.shutdownTimeout)
	defer timer.Stop()

	select {
	case <-stopped:
		log.Info("worker shutdown window: all in-flight tasks completed")
	case <-timer.C:
		log.Warn("worker shutdown window exhausted: forcing stop and failing unfinished tasks",
			zap.Duration("window", w.shutdownTimeout))
		w.server.Stop()
		<-stopped
	}

	w.sweepNonTerminal()
}

// sweepNonTerminal marks every queued/running record as failed with the
// shutdown reason. It guarantees the post-exit invariant: a query for any
// accepted request ID never returns a non-terminal state.
func (w *Worker) sweepNonTerminal() {
	if w.records == nil {
		applog.L().Warn("worker shutdown: no task record store configured; skipping sweep")
		return
	}

	ctx, cancel := context.WithTimeout(context.Background(), w.shutdownTimeout)
	defer cancel()

	n, err := w.records.FailAllNonTerminal(ctx, worker.ShutdownFailureReason, w.now())
	if err != nil {
		applog.L().Error("worker shutdown: failed to mark unfinished tasks failed", zap.Error(err))
		return
	}
	if n > 0 {
		applog.L().Warn("worker shutdown: marked unfinished tasks as failed",
			zap.Int64("count", n), zap.String("reason", worker.ShutdownFailureReason))
	}
}

// recoverInterrupted moves records stuck in running from a previous crashed
// process to a terminal failure. Best effort: failures are logged, not fatal.
func (w *Worker) recoverInterrupted(ctx context.Context) {
	if w.records == nil {
		return
	}

	recoverCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	n, err := w.records.FailRunning(recoverCtx,
		"worker: task interrupted by a previous process exit", w.now())
	if err != nil {
		applog.L().Warn("worker startup: failed to recover interrupted task records", zap.Error(err))
		return
	}
	if n > 0 {
		applog.L().Warn("worker startup: recovered interrupted task records", zap.Int64("count", n))
	}
}

func validateWorkerRegistry(reg *bootstrap.Registry) error {
	switch {
	case reg == nil:
		return errNilRegistry
	case reg.Cfg == nil:
		return errNilConfig
	case reg.Cfg.Redis.Addr == "":
		return fmt.Errorf("app: missing redis address")
	default:
		return nil
	}
}

func buildWorkerDeps(reg *bootstrap.Registry) *worker.Deps {
	deps := &worker.Deps{
		Cache: reg.Cache,
		Queue: reg.Queue,
	}
	if reg.DB != nil && reg.DB.DB() != nil {
		deps.DB = reg.DB.DB()
		records := buildTaskRecordRepository(reg)
		if records != nil {
			deps.Records = records
		}
	}
	return deps
}
