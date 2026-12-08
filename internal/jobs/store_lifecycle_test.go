package jobs

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

// runningJobSteps models a job whose step is still in progress.
func runningJobSteps() []cook.StepCompletion {
	return []cook.StepCompletion{
		makeStep("s1", cook.StepInProgress, time.Now(), 0),
	}
}

func completedJobSteps() []cook.StepCompletion {
	return []cook.StepCompletion{
		makeStep("s1", cook.StepCompleted, time.Now(), time.Second),
	}
}

func TestStore_MarkCancelledTerminalAndIdempotent(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-c", "jid-lifecycle", runningJobSteps())

	status, applied, err := store.MarkCancelled("jid-lifecycle")
	if err != nil {
		t.Fatalf("MarkCancelled: %v", err)
	}
	if status != JobCancelled || !applied {
		t.Fatalf("expected (cancelled, true), got (%s, %v)", status, applied)
	}

	// The state must be visible through the normal query path.
	got, err := store.JobStatusOf("jid-lifecycle")
	if err != nil {
		t.Fatalf("JobStatusOf: %v", err)
	}
	if got != JobCancelled {
		t.Errorf("status = %s, want cancelled", got)
	}

	// Re-marking is idempotent and reports no new transition.
	status2, applied2, err := store.MarkCancelled("jid-lifecycle")
	if err != nil {
		t.Fatalf("second MarkCancelled: %v", err)
	}
	if status2 != JobCancelled || applied2 {
		t.Errorf("expected (cancelled, false), got (%s, %v)", status2, applied2)
	}
}

func TestStore_CancelSurvivesReindex(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-r", "jid-restart", runningJobSteps())

	if _, _, err := store.MarkCancelled("jid-restart"); err != nil {
		t.Fatalf("MarkCancelled: %v", err)
	}

	// Simulate a farmer restart: a brand-new store re-indexes the same dir.
	fresh := NewStoreWithDir(dir)
	status, err := fresh.JobStatusOf("jid-restart")
	if err != nil {
		t.Fatalf("reindexed JobStatusOf: %v", err)
	}
	if status != JobCancelled {
		t.Errorf("after reindex status = %s, want cancelled (durable override)", status)
	}
}

func TestStore_MarkCancelledDoesNotRegressTerminal(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-t", "jid-done", completedJobSteps())

	status, applied, err := store.MarkCancelled("jid-done")
	if err != nil {
		t.Fatalf("MarkCancelled: %v", err)
	}
	if applied {
		t.Error("a succeeded job must not transition to cancelled")
	}
	if status != JobSucceeded {
		t.Errorf("status = %s, want succeeded preserved", status)
	}
}

func TestStore_DeleteRejectsNonTerminal(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-d", "jid-running", runningJobSteps())

	err := store.DeleteJob("jid-running")
	if !errors.Is(err, ErrJobNotTerminal) {
		t.Fatalf("expected ErrJobNotTerminal, got %v", err)
	}

	// The running job must still be queryable.
	if _, err := store.FindJob("jid-running"); err != nil {
		t.Errorf("rejected delete must not remove the job: %v", err)
	}
}

func TestStore_DeleteTerminalAndEvictsIndex(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-d", "jid-finished", completedJobSteps())

	if err := store.DeleteJob("jid-finished"); err != nil {
		t.Fatalf("DeleteJob: %v", err)
	}
	if _, err := store.FindJob("jid-finished"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("expected not found after delete, got %v", err)
	}
	// A deleted job must never reappear in listings.
	all, err := store.ListAllJobs(0)
	if err != nil {
		t.Fatalf("ListAllJobs: %v", err)
	}
	for _, s := range all {
		if s.JID == "jid-finished" {
			t.Error("deleted job reappeared in listing")
		}
	}
}

func TestStore_DeleteCancelledJob(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-d", "jid-c", runningJobSteps())
	if _, _, err := store.MarkCancelled("jid-c"); err != nil {
		t.Fatalf("MarkCancelled: %v", err)
	}
	if err := store.DeleteJob("jid-c"); err != nil {
		t.Fatalf("deleting a cancelled (terminal) job: %v", err)
	}
	if _, err := store.FindJob("jid-c"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("expected not found, got %v", err)
	}
}

func TestStore_DeleteNotFound(t *testing.T) {
	store := NewStoreWithDir(t.TempDir())
	if err := store.DeleteJob("missing"); !errors.Is(err, ErrJobNotFound) {
		t.Errorf("expected ErrJobNotFound, got %v", err)
	}
}

func TestStore_ConcurrentCancelDeleteConsistency(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-x", "jid-race", runningJobSteps())

	var wg sync.WaitGroup
	errs := make(chan error, 40)

	// Half the goroutines cancel, half attempt to delete. Only one terminal
	// outcome may ever be visible, and the final state must be internally
	// consistent. A cancel that loses the race to a delete observes
	// ErrJobNotFound, which is a valid convergent outcome, not an error.
	for i := range 20 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			if idx%2 == 0 {
				if _, _, err := store.MarkCancelled("jid-race"); err != nil &&
					!errors.Is(err, ErrJobNotFound) {
					errs <- err
				}
			} else {
				err := store.DeleteJob("jid-race")
				if err != nil && !errors.Is(err, ErrJobNotTerminal) && !errors.Is(err, ErrJobNotFound) {
					errs <- err
				}
			}
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("unexpected concurrent error: %v", err)
	}

	// Whatever won the race, repeated queries return the same answer.
	first, err1 := store.JobStatusOf("jid-race")
	second, err2 := store.JobStatusOf("jid-race")
	if (err1 == nil) != (err2 == nil) {
		t.Fatalf("inconsistent existence across queries: %v vs %v", err1, err2)
	}
	if err1 == nil && first != second {
		t.Errorf("status changed between reads: %s vs %s", first, second)
	}
	if err1 == nil && !first.IsTerminal() {
		t.Errorf("surviving job must be terminal, got %s", first)
	}
}

func TestStore_LateStepDoesNotResurrectCancelled(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	writeJobFile(t, dir, "sprout-l", "jid-late", runningJobSteps())
	if _, _, err := store.MarkCancelled("jid-late"); err != nil {
		t.Fatalf("MarkCancelled: %v", err)
	}

	// A straggler completion arrives after the cancel terminal state was set.
	late := makeStep("s2", cook.StepCompleted, time.Now(), time.Second)
	if err := store.AppendStep("sprout-l", "jid-late", late); err != nil {
		t.Fatalf("AppendStep: %v", err)
	}

	status, err := store.JobStatusOf("jid-late")
	if err != nil {
		t.Fatalf("JobStatusOf: %v", err)
	}
	if status != JobCancelled {
		t.Errorf("late step resurrected status to %s, want cancelled", status)
	}
}

func TestStore_RecordCreationThenSteps(t *testing.T) {
	dir := t.TempDir()
	store := NewStoreWithDir(dir)
	err := store.RecordJobCreation("sprout-n", "jid-new",
		[]cook.Step{{ID: "s1"}, {ID: "s2"}}, "UINVOKER")
	if err != nil {
		t.Fatalf("RecordJobCreation: %v", err)
	}

	status, err := store.JobStatusOf("jid-new")
	if err != nil {
		t.Fatalf("JobStatusOf: %v", err)
	}
	if status != JobPending {
		t.Errorf("new job status = %s, want pending", status)
	}

	// Duplicate creation is a no-op.
	if err := store.RecordJobCreation("sprout-n", "jid-new",
		[]cook.Step{{ID: "s1"}}, "UOTHER"); err != nil {
		t.Fatalf("duplicate creation: %v", err)
	}
	summary, err := store.FindJob("jid-new")
	if err != nil {
		t.Fatalf("FindJob: %v", err)
	}
	if summary.InvokedBy != "UINVOKER" {
		t.Errorf("duplicate creation overwrote invoker: %s", summary.InvokedBy)
	}

	// Appending a completion moves the job out of pending.
	if err := store.AppendStep("sprout-n", "jid-new",
		makeStep("s1", cook.StepInProgress, time.Now(), 0)); err != nil {
		t.Fatalf("AppendStep: %v", err)
	}
	status, _ = store.JobStatusOf("jid-new")
	if status != JobRunning {
		t.Errorf("after in-progress step status = %s, want running", status)
	}
}
