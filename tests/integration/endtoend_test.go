//go:build integration

package integration_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"

	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/service"
	"github.com/arixbit/ginblade/internal/worker"
)

// TestEndToEndSubmissionThroughAsynq drives the full path: an idempotent
// submission enqueues one asynq task, an embedded worker consumes it and the
// durable record reaches the succeeded terminal state.
func TestEndToEndSubmissionThroughAsynq(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, store := newTaskRecordDB(t, ctx)
	q := newIntegrationQueue(t)
	svc := service.NewTaskService(store, q, lifecycle.NewGate(), time.Hour)

	opt := asynq.RedisClientOpt{
		Addr:     requireEnv(t, "TEST_REDIS_ADDR"),
		Password: "",
		DB:       requireIntEnv(t, "TEST_REDIS_QUEUE_DB"),
	}
	srv := asynq.NewServer(opt, asynq.Config{
		Concurrency: 4,
		Queues:      map[string]int{q.queue: 1},
	})
	mux := asynq.NewServeMux()
	deps := &worker.Deps{Records: store, Executor: worker.ExampleExecutor{}}
	worker.RegisterHandlers(mux, deps)

	srvErr := make(chan error, 1)
	go func() { srvErr <- srv.Run(mux) }()
	t.Cleanup(func() {
		srv.Shutdown()
		select {
		case <-srvErr:
		case <-time.After(5 * time.Second):
			srv.Stop()
		}
	})

	requestID := "e2e-" + strings.ReplaceAll(uuid.NewString(), "-", "")
	res, err := svc.SubmitTask(ctx, &service.SubmitTaskReq{Name: "demo", RequestID: requestID})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	if res.Replayed {
		t.Fatal("first submission must not be a replay")
	}

	// Poll until the worker drives the record to a terminal state.
	deadline := time.Now().Add(20 * time.Second)
	var final *model.TaskRecord
	for time.Now().Before(deadline) {
		final, err = store.GetByRequestID(ctx, requestID)
		if err != nil {
			t.Fatalf("get record: %v", err)
		}
		if model.IsTerminalState(final.State) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if final == nil || !model.IsTerminalState(final.State) {
		t.Fatalf("record never reached terminal state: %+v", final)
	}
	if final.State != model.TaskStateSucceeded {
		t.Fatalf("state = %q, want succeeded (reason=%q)", final.State, final.ErrorReason)
	}
	if final.Result == "" {
		t.Fatal("expected a non-empty execution result")
	}

	// A replay after completion returns the same terminal result, no new run.
	replay, err := svc.SubmitTask(ctx, &service.SubmitTaskReq{Name: "demo", RequestID: requestID})
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if !replay.Replayed || replay.Task.State != model.TaskStateSucceeded {
		t.Fatalf("replay = %+v, want replayed succeeded", replay)
	}
}
