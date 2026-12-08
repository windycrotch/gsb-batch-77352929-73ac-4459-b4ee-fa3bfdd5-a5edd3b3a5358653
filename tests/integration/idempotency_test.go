//go:build integration

package integration_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/hibiken/asynq"

	"github.com/arixbit/ginblade/internal/idempotency"
	"github.com/arixbit/ginblade/internal/lifecycle"
	"github.com/arixbit/ginblade/internal/model"
	"github.com/arixbit/ginblade/internal/repository"
	"github.com/arixbit/ginblade/internal/service"
	"github.com/arixbit/ginblade/internal/task"
	"github.com/arixbit/ginblade/internal/taskqueue"
	"github.com/arixbit/ginblade/pkg/database"
)

// newTaskRecordDB opens an isolated schema with the task_records table.
func newTaskRecordDB(t *testing.T, ctx context.Context) (*database.DBManager, *repository.TaskRecordRepository) {
	t.Helper()

	baseDSN := requireEnv(t, "TEST_POSTGRES_DSN")
	admin, err := database.Init(testDatabaseConfig(baseDSN))
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })

	schema := "go_task_it_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if err := admin.DB().WithContext(ctx).Exec("CREATE SCHEMA " + quoteIdentifier(schema)).Error; err != nil {
		t.Fatalf("create schema: %v", err)
	}
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), dependencyTimeout)
		defer cancel()
		_ = admin.DB().WithContext(c).Exec("DROP SCHEMA IF EXISTS " + quoteIdentifier(schema) + " CASCADE").Error
	})

	dsn, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	q := dsn.Query()
	q.Set("search_path", schema)
	dsn.RawQuery = q.Encode()

	mgr, err := database.Init(testDatabaseConfig(dsn.String()))
	if err != nil {
		t.Fatalf("open isolated db: %v", err)
	}
	t.Cleanup(func() { _ = mgr.Close() })

	if err := mgr.DB().WithContext(ctx).AutoMigrate(&model.TaskRecord{}); err != nil {
		t.Fatalf("migrate task_records: %v", err)
	}
	return mgr, repository.NewTaskRecordRepository(mgr.DB())
}

type integrationQueue struct {
	client *asynq.Client
	queue  string
}

func newIntegrationQueue(t *testing.T) *integrationQueue {
	t.Helper()
	opt := asynq.RedisClientOpt{
		Addr:     requireEnv(t, "TEST_REDIS_ADDR"),
		Password: "",
		DB:       requireIntEnv(t, "TEST_REDIS_QUEUE_DB"),
	}
	client := asynq.NewClient(opt)
	t.Cleanup(func() { _ = client.Close() })

	inspector := asynq.NewInspector(opt)
	t.Cleanup(func() { _ = inspector.Close() })
	queueName := "task_it_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	t.Cleanup(func() {
		_ = inspector.DeleteQueue(queueName, true)
	})
	return &integrationQueue{client: client, queue: queueName}
}

func (q *integrationQueue) Available() bool { return true }

func (q *integrationQueue) Enqueue(ctx context.Context, tk *asynq.Task, opts ...asynq.Option) (*asynq.TaskInfo, error) {
	all := append([]asynq.Option{asynq.Queue(q.queue)}, opts...)
	return q.client.EnqueueContext(ctx, tk, all...)
}

func TestIdempotentSubmissionPostgresIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, store := newTaskRecordDB(t, ctx)
	q := newIntegrationQueue(t)
	svc := service.NewTaskService(store, q, lifecycle.NewGate(), time.Hour)

	requestID := "it-" + strings.ReplaceAll(uuid.NewString(), "-", "")

	const n = 200
	var wg sync.WaitGroup
	var replayed, failures int64
	start := make(chan struct{})
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			res, err := svc.SubmitTask(ctx, &service.SubmitTaskReq{Name: "demo", RequestID: requestID})
			if err != nil {
				atomic.AddInt64(&failures, 1)
				return
			}
			if res.Replayed {
				atomic.AddInt64(&replayed, 1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if failures != 0 {
		t.Fatalf("got %d submission failures", failures)
	}
	if replayed != n-1 {
		t.Fatalf("replayed = %d, want %d", replayed, n-1)
	}

	record, err := store.GetByRequestID(ctx, requestID)
	if err != nil {
		t.Fatalf("get record: %v", err)
	}
	if record.State != model.TaskStateQueued {
		t.Fatalf("state = %q, want queued", record.State)
	}
}

func TestTaskStateMachineAndShutdownSweepIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	_, store := newTaskRecordDB(t, ctx)
	now := time.Now()

	queued := &model.TaskRecord{RequestID: "q-1", Name: "n", State: model.TaskStateQueued, ExpiresAt: now.Add(time.Hour)}
	running := &model.TaskRecord{RequestID: "r-1", Name: "n", State: model.TaskStateQueued, ExpiresAt: now.Add(time.Hour)}
	done := &model.TaskRecord{RequestID: "s-1", Name: "n", State: model.TaskStateQueued, ExpiresAt: now.Add(time.Hour)}
	for _, r := range []*model.TaskRecord{queued, running, done} {
		if err := store.Create(ctx, r); err != nil {
			t.Fatalf("seed create: %v", err)
		}
	}

	// One-way transitions.
	if err := store.MarkRunning(ctx, running.ID, now); err != nil {
		t.Fatalf("MarkRunning(running): %v", err)
	}
	if err := store.MarkRunning(ctx, done.ID, now); err != nil {
		t.Fatalf("MarkRunning(done): %v", err)
	}
	if err := store.MarkSucceeded(ctx, done.ID, "result-x", now); err != nil {
		t.Fatalf("MarkSucceeded: %v", err)
	}

	// A terminal record must not regress: MarkRunning on succeeded affects 0 rows.
	if err := store.MarkRunning(ctx, done.ID, now); !errors.Is(err, repository.ErrStateTransitionConflict) {
		t.Fatalf("terminal regression err = %v, want ErrStateTransitionConflict", err)
	}

	// Shutdown sweep fails only the still non-terminal records.
	failed, err := store.FailAllNonTerminal(ctx, "shutdown window exhausted", now)
	if err != nil {
		t.Fatalf("FailAllNonTerminal: %v", err)
	}
	if failed != 2 {
		t.Fatalf("swept count = %d, want 2", failed)
	}

	got, err := store.GetByRequestID(ctx, "s-1")
	if err != nil || got.State != model.TaskStateSucceeded || got.Result != "result-x" {
		t.Fatalf("succeeded record altered: %+v err=%v", got, err)
	}
	for _, id := range []string{"q-1", "r-1"} {
		r, err := store.GetByRequestID(ctx, id)
		if err != nil {
			t.Fatalf("get %s: %v", id, err)
		}
		if r.State != model.TaskStateFailed || r.ErrorReason == "" {
			t.Fatalf("%s = state %q reason %q, want failed with reason", id, r.State, r.ErrorReason)
		}
	}
}

func TestPartialUniqueIndexRejectsDuplicateIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	_, store := newTaskRecordDB(t, ctx)
	now := time.Now()

	first := &model.TaskRecord{RequestID: "dup-1", Name: "n", State: model.TaskStateQueued, ExpiresAt: now.Add(time.Hour)}
	if err := store.Create(ctx, first); err != nil {
		t.Fatalf("first create: %v", err)
	}
	second := &model.TaskRecord{RequestID: "dup-1", Name: "n", State: model.TaskStateQueued, ExpiresAt: now.Add(time.Hour)}
	if err := store.Create(ctx, second); !errors.Is(err, repository.ErrDuplicateRequestID) {
		t.Fatalf("duplicate err = %v, want ErrDuplicateRequestID", err)
	}

	// Anonymous records share an empty request ID and must not collide.
	for i := range 3 {
		anon := &model.TaskRecord{RequestID: "", Name: "n", State: model.TaskStateQueued}
		if err := store.Create(ctx, anon); err != nil {
			t.Fatalf("anonymous create %d: %v", i, err)
		}
	}
}

func TestAsynqTaskIDDedupIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	q := newIntegrationQueue(t)
	wrapper := taskqueue.NewQueue(q.client)

	tk, err := task.NewExampleTask("demo", task.WithRequestID("req-dedup"))
	if err != nil {
		t.Fatalf("NewExampleTask: %v", err)
	}
	taskID := "idem:req-dedup"
	if _, err := wrapper.Enqueue(ctx, tk, asynq.Queue(q.queue), asynq.TaskID(taskID)); err != nil {
		t.Fatalf("first enqueue: %v", err)
	}
	_, err = wrapper.Enqueue(ctx, tk, asynq.Queue(q.queue), asynq.TaskID(taskID))
	if !errors.Is(err, asynq.ErrTaskIDConflict) {
		t.Fatalf("second enqueue err = %v, want ErrTaskIDConflict", err)
	}
}

func TestIdempotencyKeyValidationRulesIntegration(t *testing.T) {
	// Sanity-check the documented format contract end to end.
	if err := idempotency.Validate("valid-key_1.2:3"); err != nil {
		t.Fatalf("valid key rejected: %v", err)
	}
	for _, bad := range []string{"", "with space", "-dash", "a/b"} {
		if err := idempotency.Validate(bad); err == nil {
			t.Fatalf("invalid key %q accepted", bad)
		}
	}
}
