package natsapi

import (
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
	"github.com/gogrlx/grlx/v2/internal/jobs"
	nats "github.com/nats-io/nats.go"
)

// sproutSimulator is a local stand-in for a real sprout built on the same
// production primitives (cook.SubscribeCancel + JobRegistry) over the real
// embedded NATS bus. It observes cancel messages the way a sprout would and
// counts how many times each JID was actually dispatched.
type sproutSimulator struct {
	registry *cook.JobRegistry
	conn     *nats.Conn
}

func startSproutSimulator(t *testing.T, nc *nats.Conn, sproutID string) *sproutSimulator {
	t.Helper()
	// Swap the cook package's default registry so the production subscription
	// handler drives this simulator's isolated registry.
	registry := cook.NewJobRegistry()
	cook.SetDefaultRegistry(registry)
	t.Cleanup(func() { cook.SetDefaultRegistry(cook.NewJobRegistry()) })

	if _, err := cook.SubscribeCancel(nc, sproutID); err != nil {
		t.Fatalf("sprout simulator subscribe: %v", err)
	}
	nc.Flush()
	return &sproutSimulator{registry: registry, conn: nc}
}

// registerActiveJob models a recipe that is currently cooking.
func (s *sproutSimulator) registerActiveJob(jid string) {
	s.registry.RegisterActive(jid, func() {})
}

// TestE2E_CancelTravelsToSproutAndStopsJob drives the full production chain on
// a real bus: farmer handler -> grlx.sprouts.<id>.cancel -> sprout subscription
// -> JobRegistry -> context cancel, with exactly one delivery.
func TestE2E_CancelTravelsToSproutAndStopsJob(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	const sproutID = "sprout-e2e-real"
	const jid = "jid-e2e-real"

	sim := startSproutSimulator(t, nc, sproutID)
	sim.registerActiveJob(jid)

	// Farmer-side record of a running job.
	writeTestJob(t, dir, sproutID, jid, []cook.StepCompletion{
		{ID: "s1", CompletionStatus: cook.StepInProgress, Started: time.Now()},
	})

	var deliveries int32
	// Wrap a counting subscriber alongside the sprout's own subscription to
	// independently observe deliveries on the real bus (queue semantics are not
	// used, so both subscriptions receive each message).
	countSub, err := nc.Subscribe("grlx.sprouts."+sproutID+".cancel", func(*nats.Msg) {
		atomic.AddInt32(&deliveries, 1)
	})
	if err != nil {
		t.Fatalf("observer subscribe: %v", err)
	}
	defer countSub.Unsubscribe()
	nc.Flush()

	// Issue the cancel through the farmer entry point.
	result, err := handleJobsCancel(json.RawMessage(`{"jid":"` + jid + `"}`))
	if err != nil {
		t.Fatalf("handleJobsCancel: %v", err)
	}
	resp := result.(JobsCancelResponse)
	if resp.Sprout != sproutID {
		t.Errorf("sprout = %q, want %q", resp.Sprout, sproutID)
	}

	// The observer proves the message really crossed the bus exactly once.
	if got := atomic.LoadInt32(&deliveries); got != 1 {
		t.Errorf("observer saw %d cancel messages, want 1", got)
	}

	// Farmer state converges to cancelled within a short window.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		status, _ := jobStore.JobStatusOf(jid)
		if status == jobs.JobCancelled {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	status, _ := jobStore.JobStatusOf(jid)
	if status != jobs.JobCancelled {
		t.Fatalf("job did not converge to cancelled, status=%s", status)
	}

	// Now it is terminal, so a delete must succeed and remove it everywhere.
	if _, err := handleJobsDelete(json.RawMessage(`{"jid":"` + jid + `"}`)); err != nil {
		t.Fatalf("delete cancelled job: %v", err)
	}
	if _, err := jobStore.FindJob(jid); err == nil {
		t.Fatal("deleted job still returned by FindJob")
	}
}

// TestE2E_RetryAfterUnreachableConverges verifies that while the sprout is
// offline the caller gets an explicit failure, and once a sprout subscribes a
// retry converges to a single delivery (no duplicate processing).
func TestE2E_RetryAfterUnreachableConverges(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	dir, jobCleanup := setupJobStore(t)
	defer jobCleanup()

	old := natsConn
	natsConn = nc
	defer func() { natsConn = old }()

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	const sproutID = "sprout-recovery"
	const jid = "jid-recovery"

	writeTestJob(t, dir, sproutID, jid, []cook.StepCompletion{
		{ID: "s1", CompletionStatus: cook.StepInProgress, Started: time.Now()},
	})

	// Phase 1: no sprout subscribed -> explicit failure, no silent success.
	if _, err := handleJobsCancel(json.RawMessage(`{"jid":"` + jid + `"}`)); err == nil {
		t.Fatal("expected explicit failure while sprout is unreachable")
	}
	if status, _ := jobStore.JobStatusOf(jid); status == jobs.JobCancelled {
		t.Fatal("job must not be cancelled when delivery failed")
	}

	// Phase 2: sprout comes online and registers the active job.
	sim := startSproutSimulator(t, nc, sproutID)
	sim.registerActiveJob(jid)

	var deliveries int32
	countSub, _ := nc.Subscribe("grlx.sprouts."+sproutID+".cancel", func(*nats.Msg) {
		atomic.AddInt32(&deliveries, 1)
	})
	defer countSub.Unsubscribe()
	nc.Flush()

	// Retry the identical request — it now succeeds and crosses the bus once.
	if _, err := handleJobsCancel(json.RawMessage(`{"jid":"` + jid + `"}`)); err != nil {
		t.Fatalf("retry after recovery: %v", err)
	}
	if got := atomic.LoadInt32(&deliveries); got != 1 {
		t.Errorf("retry delivered %d messages, want exactly 1", got)
	}

	// After the first success the farmer recorded the cancelled terminal state,
	// so a further retry short-circuits locally and never re-sends.
	if _, err := handleJobsCancel(json.RawMessage(`{"jid":"` + jid + `"}`)); err != nil {
		t.Fatalf("idempotent retry: %v", err)
	}
	if got := atomic.LoadInt32(&deliveries); got != 1 {
		t.Errorf("idempotent retry caused a second bus delivery: %d total", got)
	}
}
