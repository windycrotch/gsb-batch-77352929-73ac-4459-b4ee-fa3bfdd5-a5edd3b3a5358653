//go:build integration

package app_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"

	app "github.com/arixbit/ginblade/internal"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/task"
	"github.com/arixbit/ginblade/internal/worker"
	"github.com/arixbit/ginblade/pkg/database"
)

// slowExecutor blocks until released, simulating a task longer than the
// shutdown window so the forced-stop + failure-sweep path is exercised.
type slowExecutor struct{ release chan struct{} }

func (e slowExecutor) Execute(ctx context.Context, _ string) (string, error) {
	select {
	case <-e.release:
		return "done", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

// TestWorkerShutdownFailsUnfinishedTasks drives a real asynq server: a task
// starts, SIGTERM-equivalent cancellation arrives, the short shutdown window
// is exhausted, and the durable record must end in a failed terminal state.
func TestWorkerShutdownFailsUnfinishedTasks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	baseDSN := os.Getenv("TEST_POSTGRES_DSN")
	admin, err := database.Init(database.Config{DSN: baseDSN, LogLevel: "silent", MaxOpenConns: 5, MaxIdleConns: 5})
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	schema := "go_shutdown_it_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := admin.DB().WithContext(ctx).Exec("CREATE SCHEMA " + schema).Error; err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		c, cfn := context.WithTimeout(context.Background(), 10*time.Second)
		defer cfn()
		_ = admin.DB().WithContext(c).Exec("DROP SCHEMA IF EXISTS " + schema + " CASCADE").Error
	})

	dsn := baseDSN + "&search_path=" + schema
	dbMgr, err := database.Init(database.Config{DSN: dsn, LogLevel: "silent", MaxOpenConns: 5, MaxIdleConns: 5})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = dbMgr.Close() })
	if err := dbMgr.DB().WithContext(ctx).AutoMigrate(&model.TaskRecord{}); err != nil {
		t.Fatalf("migrate: %v", err)
	}
	store := repository.NewTaskRecordRepository(dbMgr.DB())

	opt := asynq.RedisClientOpt{
		Addr:     os.Getenv("TEST_REDIS_ADDR"),
		Password: "",
		DB:       15,
	}
	queueName := "shutdown_it_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	inspector := asynq.NewInspector(opt)
	t.Cleanup(func() { _ = inspector.DeleteQueue(queueName, true) })

	release := make(chan struct{})
	srv := asynq.NewServer(opt, asynq.Config{
		Concurrency: 2,
		Queues:      map[string]int{queueName: 1},
	})
	mux := asynq.NewServeMux()
	worker.RegisterHandlers(mux, &worker.Deps{
		Records:  store,
		Executor: slowExecutor{release: release},
	})

	const window = 1500 * time.Millisecond
	w := app.NewWorkerForTest(srv, mux, store, window)

	// Seed a queued record and enqueue the matching task.
	requestID := "shut-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	record := &model.TaskRecord{
		RequestID: requestID, Name: "slow", State: model.TaskStateQueued,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	if err := store.Create(ctx, record); err != nil {
		t.Fatalf("seed record: %v", err)
	}
	tk, err := task.NewExampleTask("slow", task.WithRequestID(requestID))
	if err != nil {
		t.Fatalf("new task: %v", err)
	}
	client := asynq.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })
	if _, err := client.EnqueueContext(ctx, tk, asynq.Queue(queueName)); err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	// A pure queued record with no asynq delivery. It is never picked up by a
	// worker, so the shutdown sweep must deterministically fail it with the
	// documented shutdown reason.
	pendingID := "pending-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	pending := &model.TaskRecord{
		RequestID: pendingID, Name: "never-started", State: model.TaskStateQueued,
		ExpiresAt: time.Now().Add(time.Hour),
	}
	if err := store.Create(ctx, pending); err != nil {
		t.Fatalf("seed pending record: %v", err)
	}

	// Start the worker so the enqueued task is picked up and the record moves
	// to running while the executor stays blocked on release.
	runCtx, stop := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() { runDone <- w.Run(runCtx) }()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		r, gErr := store.GetByRequestID(ctx, requestID)
		if gErr == nil && r.State == model.TaskStateRunning {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if r, _ := store.GetByRequestID(ctx, requestID); r.State != model.TaskStateRunning {
		stop()
		t.Fatalf("record never started: %q", r.State)
	}

	// Fire the SIGTERM-equivalent and run the bounded shutdown. The executor
	// stays blocked so the window must expire and force the failure sweep.
	stop()

	select {
	case <-runDone:
	case <-time.After(window + 8*time.Second):
		t.Fatal("worker did not exit within the shutdown window")
	}
	close(release)

	// The in-flight task ends failed with some recorded reason (either the
	// executor's context-cancellation failure or the shutdown sweep).
	final, err := store.GetByRequestID(context.Background(), requestID)
	if err != nil {
		t.Fatalf("reload in-flight record: %v", err)
	}
	if final.State != model.TaskStateFailed {
		t.Fatalf("in-flight post-shutdown state = %q, want failed", final.State)
	}
	if final.ErrorReason == "" {
		t.Fatal("failed in-flight record must record a reason")
	}

	// The never-started queued task is failed specifically by the sweep.
	swept, err := store.GetByRequestID(context.Background(), pendingID)
	if err != nil {
		t.Fatalf("reload pending record: %v", err)
	}
	if swept.State != model.TaskStateFailed {
		t.Fatalf("pending post-shutdown state = %q, want failed", swept.State)
	}
	if swept.ErrorReason != worker.ShutdownFailureReason {
		t.Fatalf("pending reason = %q, want %q", swept.ErrorReason, worker.ShutdownFailureReason)
	}
}
