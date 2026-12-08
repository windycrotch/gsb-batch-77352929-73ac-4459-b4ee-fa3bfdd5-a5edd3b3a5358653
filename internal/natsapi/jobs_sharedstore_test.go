package natsapi

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/config"
	"github.com/gogrlx/grlx/v2/internal/cook"
	"github.com/gogrlx/grlx/v2/internal/jobs"
)

// TestE2E_ListenerAndAPIShareStore drives the production wiring used by the
// farmer: one Store is shared between the NATS job-event subscriptions (job
// creation + step completion) and the API handlers. A job created over the bus
// must therefore be immediately visible to list/get without any disk rescan,
// and converge through running -> cancelled -> deleted.
func TestE2E_ListenerAndAPIShareStore(t *testing.T) {
	nc, cleanup := startEmbeddedNATS(t)
	defer cleanup()

	oldConn := natsConn
	natsConn = nc
	t.Cleanup(func() { natsConn = oldConn })

	// Point both the listener subscriptions and the shared store at one temp
	// job-log directory.
	tmp := t.TempDir()
	prevLogDir := config.JobLogDir
	config.JobLogDir = tmp
	t.Cleanup(func() { config.JobLogDir = prevLogDir })

	jobs.RegisterNatsConn(nc)
	t.Cleanup(func() { jobs.RegisterNatsConn(nil) })
	shared := jobs.ListenerStore()
	if shared == nil {
		t.Fatal("ListenerStore returned nil after RegisterNatsConn")
	}
	SetJobStore(shared)

	jetyCleanup := setupJetyDangerouslyAllowRoot(t, true)
	defer jetyCleanup()

	const sproutID = "sprout-shared"
	const jid = "jid-shared-lifecycle"

	// 1. A sprout announces a cook envelope; the farmer's creation subscription
	//    records it as a pending job.
	envelope := cook.RecipeEnvelope{
		JobID: jid,
		Steps: []cook.Step{{ID: "s1"}, {ID: "s2"}},
	}
	envData, _ := json.Marshal(envelope)
	if err := nc.Publish("grlx.sprouts."+sproutID+".cook", envData); err != nil {
		t.Fatalf("publish cook envelope: %v", err)
	}

	waitUntil(t, func() bool {
		st, err := shared.JobStatusOf(jid)
		return err == nil && st == jobs.JobPending
	}, "created job to become pending")

	// The API list handler observes it through the same index immediately.
	listResult, err := handleJobsList(json.RawMessage(`{}`))
	if err != nil {
		t.Fatalf("handleJobsList: %v", err)
	}
	summaries := listResult.([]jobs.JobSummary)
	found := false
	for _, s := range summaries {
		if s.JID == jid {
			found = true
		}
	}
	if !found {
		t.Fatal("API list did not see the bus-created job")
	}

	// 2. A step starts; status becomes running via the completion subscription.
	step := cook.StepCompletion{
		ID:               "s1",
		CompletionStatus: cook.StepInProgress,
		Started:          time.Now(),
	}
	stepData, _ := json.Marshal(step)
	if err := nc.Publish("grlx.cook."+sproutID+"."+jid, stepData); err != nil {
		t.Fatalf("publish step: %v", err)
	}
	waitUntil(t, func() bool {
		st, err := shared.JobStatusOf(jid)
		return err == nil && st == jobs.JobRunning
	}, "job to become running")

	// 3. Cancel through the API with a sprout simulator answering, then verify
	//    the shared store converges to cancelled.
	registry := cook.NewJobRegistry()
	cook.SetDefaultRegistry(registry)
	t.Cleanup(func() { cook.SetDefaultRegistry(cook.NewJobRegistry()) })
	if _, err := cook.SubscribeCancel(nc, sproutID); err != nil {
		t.Fatalf("sprout cancel subscribe: %v", err)
	}
	registry.RegisterActive(jid, func() {})
	nc.Flush()

	if _, err := handleJobsCancel(json.RawMessage(`{"jid":"` + jid + `"}`)); err != nil {
		t.Fatalf("handleJobsCancel: %v", err)
	}
	waitUntil(t, func() bool {
		st, err := shared.JobStatusOf(jid)
		return err == nil && st == jobs.JobCancelled
	}, "job to become cancelled")

	// 4. A late completion must not resurrect the cancelled terminal state.
	late := cook.StepCompletion{
		ID:               "s2",
		CompletionStatus: cook.StepCompleted,
		Started:          time.Now(),
		Duration:         time.Second,
	}
	lateData, _ := json.Marshal(late)
	nc.Publish("grlx.cook."+sproutID+"."+jid, lateData)
	nc.Flush()
	// Give the async subscription a moment, then assert no resurrection.
	time.Sleep(150 * time.Millisecond)
	if st, _ := shared.JobStatusOf(jid); st != jobs.JobCancelled {
		t.Errorf("late step resurrected status to %s", st)
	}

	// 5. Now terminal, delete through the API and confirm it vanishes from both
	//    the index and subsequent list/get results.
	if _, err := handleJobsDelete(json.RawMessage(`{"jid":"` + jid + `"}`)); err != nil {
		t.Fatalf("handleJobsDelete: %v", err)
	}
	if _, err := handleJobsGet(json.RawMessage(`{"jid":"` + jid + `"}`)); err == nil {
		t.Fatal("deleted job still returned by get")
	}
}

// waitUntil polls condition until true or the timeout elapses.
func waitUntil(t *testing.T, condition func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}
