package natsapi

import (
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
	"github.com/gogrlx/grlx/v2/internal/jobs"
	nats "github.com/nats-io/nats.go"
)

// writeRunningJob creates a job whose single step is in progress so it is in a
// cancellable state.
func writeRunningJob(t *testing.T, dir, sproutID, jid string) {
	t.Helper()
	writeTestJob(t, dir, sproutID, jid, []cook.StepCompletion{
		{ID: "s1", CompletionStatus: cook.StepInProgress, Started: time.Now()},
	})
}

func TestHandleJobsCancel_BusUnavailable(t *testing.T) {
	dir, cleanup := setupJobStore(t)
	defer cleanup()

	old := natsConn
	natsConn = nil
	defer func() { natsConn = old }()

	writeRunningJob(t, dir, "sprout-bus", "jid-bus-down")

	_, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-bus-down"}`))
	if !errors.Is(err, ErrCancelBusUnavailable) {
		t.Fatalf("expected ErrCancelBusUnavailable, got %v", err)
	}

	// Nothing was marked cancelled: the failure must not be a silent success.
	status, _ := jobStore.JobStatusOf("jid-bus-down")
	if status == jobs.JobCancelled {
		t.Error("job must not be marked cancelled when the bus is down")
	}
}

func TestHandleJobsCancel_SproutUnreachableTimeout(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	writeRunningJob(t, dir, "sprout-ghost", "jid-no-answer")
	// No subscriber for grlx.sprouts.sprout-ghost.cancel -> request times out.

	_, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-no-answer"}`))
	if !errors.Is(err, ErrSproutUnreachable) {
		t.Fatalf("expected ErrSproutUnreachable, got %v", err)
	}

	// A failed delivery must not flip the job to cancelled.
	status, _ := jobStore.JobStatusOf("jid-no-answer")
	if status == jobs.JobCancelled {
		t.Error("unreachable sprout must not produce a cancelled state")
	}
}

func TestHandleJobsCancel_TerminalJobRejected(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	// A succeeded job is terminal and cannot be cancelled.
	writeTestJob(t, dir, "sprout-done", "jid-succeeded", []cook.StepCompletion{
		{ID: "s1", CompletionStatus: cook.StepCompleted, Started: time.Now(), Duration: time.Second},
	})

	_, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-succeeded"}`))
	if !errors.Is(err, ErrJobNotCancellable) {
		t.Fatalf("expected ErrJobNotCancellable, got %v", err)
	}
}

func TestHandleJobsCancel_AlreadyCancelledIdempotent(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	writeRunningJob(t, dir, "sprout-idem", "jid-already-cancelled")
	if _, _, err := jobStore.MarkCancelled("jid-already-cancelled"); err != nil {
		t.Fatalf("seed cancelled state: %v", err)
	}

	// No sprout subscriber needed: the handler must short-circuit before
	// touching the bus.
	result, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-already-cancelled"}`))
	if err != nil {
		t.Fatalf("idempotent cancel: %v", err)
	}
	resp, ok := result.(JobsCancelResponse)
	if !ok {
		t.Fatalf("result type = %T", result)
	}
	if resp.JID != "jid-already-cancelled" {
		t.Errorf("unexpected jid %q", resp.JID)
	}
}

// TestHandleJobsCancel_ConcurrentCoalesce proves that 200 concurrent cancel
// requests for one JID result in exactly one cancel message to the sprout.
func TestHandleJobsCancel_ConcurrentCoalesce(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	writeRunningJob(t, dir, "sprout-coal", "jid-coalesce")

	var deliveries int32
	nc.Subscribe("grlx.sprouts.sprout-coal.cancel", func(msg *nats.Msg) {
		atomic.AddInt32(&deliveries, 1)
		ack, _ := json.Marshal(cook.CancelAck{Acknowledged: true, JobID: "jid-coalesce", Cancelled: true})
		msg.Respond(ack)
	})
	nc.Flush()

	const callers = 200
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			_, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-coalesce"}`))
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent cancel error: %v", err)
	}

	if got := atomic.LoadInt32(&deliveries); got != 1 {
		t.Errorf("sprout received %d cancel messages, want exactly 1", got)
	}
	status, _ := jobStore.JobStatusOf("jid-coalesce")
	if status != jobs.JobCancelled {
		t.Errorf("final status = %s, want cancelled", status)
	}
}

func TestHandleJobsCancel_SproutRejectsUnknownJob(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	writeRunningJob(t, dir, "sprout-reject", "jid-rejected")
	nc.Subscribe("grlx.sprouts.sprout-reject.cancel", func(msg *nats.Msg) {
		ack, _ := json.Marshal(cook.CancelAck{Acknowledged: false, Reason: "unknown job id"})
		msg.Respond(ack)
	})
	nc.Flush()

	_, err := handleJobsCancel(json.RawMessage(`{"jid":"jid-rejected"}`))
	if !errors.Is(err, ErrSproutUnreachable) {
		t.Fatalf("expected ErrSproutUnreachable on negative ack, got %v", err)
	}
	status, _ := jobStore.JobStatusOf("jid-rejected")
	if status == jobs.JobCancelled {
		t.Error("negative ack must not mark the job cancelled")
	}
}

func TestHandleJobsDelete_RejectsRunningJob(t *testing.T) {
	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	writeRunningJob(t, dir, "sprout-del", "jid-running-del")

	_, err := handleJobsDelete(json.RawMessage(`{"jid":"jid-running-del"}`))
	if !errors.Is(err, jobs.ErrJobNotTerminal) {
		t.Fatalf("expected ErrJobNotTerminal, got %v", err)
	}
	if _, err := jobStore.FindJob("jid-running-del"); err != nil {
		t.Error("rejected delete must leave the job in place")
	}
}

// TestHandleJobsDelete_ConcurrentIdempotent fires many deletes at one terminal
// job; exactly one removes it and the rest converge without an unexpected error.
func TestHandleJobsDelete_ConcurrentIdempotent(t *testing.T) {
	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	writeTestJob(t, dir, "sprout-del2", "jid-del-once", []cook.StepCompletion{
		{ID: "s1", CompletionStatus: cook.StepCompleted, Started: time.Now(), Duration: time.Second},
	})

	const callers = 50
	var wg sync.WaitGroup
	errs := make(chan error, callers)
	wg.Add(callers)
	for range callers {
		go func() {
			defer wg.Done()
			_, err := handleJobsDelete(json.RawMessage(`{"jid":"jid-del-once"}`))
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent delete error: %v", err)
	}

	if _, err := jobStore.FindJob("jid-del-once"); !errors.Is(err, jobs.ErrJobNotFound) {
		t.Errorf("job should be gone after concurrent deletes, got %v", err)
	}
}
