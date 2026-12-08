package refreshlab_test

import (
	"context"
	"testing"
	"time"

	"github.com/adrianliechti/loop/pkg/refreshlab"
)

// TestAcceptance200 is the reproducible acceptance sample from the task:
// 200 targets with 20% persistent failures, multiple refresh rounds, then
// coalescing, config-change ordering and cancellation cleanup. It asserts the
// exact thresholds (P95 < 2s per round, cleanup < 1s) and the accounting
// invariants; run it with:
//
//	go test ./pkg/refreshlab/... -run TestAcceptance200 -v
func TestAcceptance200(t *testing.T) {
	report := refreshlab.RunAcceptance(context.Background(), refreshlab.DefaultConfig())

	t.Log("\n" + refreshlab.FormatReport(report))

	for _, check := range report.Checks {
		if !check.OK {
			t.Errorf("check %q failed: %s", check.Name, check.Detail)
		}
	}

	if !report.OK {
		t.Fatal("acceptance scenario did not meet all criteria")
	}
}

// TestAcceptanceSmall is a fast variant used by the normal test suite: same
// code paths and invariants at a small scale so `go test ./...` stays quick.
func TestAcceptanceSmall(t *testing.T) {
	cfg := refreshlab.Config{
		Targets:         24,
		FailureEvery:    4, // 6 persistent failures = 25%
		Rounds:          6,
		P95Limit:        2 * time.Second,
		CleanupLimit:    time.Second,
		CoalesceCallers: 8,
	}

	report := refreshlab.RunAcceptance(context.Background(), cfg)

	for _, check := range report.Checks {
		if !check.OK {
			t.Errorf("check %q failed: %s", check.Name, check.Detail)
		}
	}

	if !report.OK {
		t.Fatalf("small acceptance scenario failed:\n%s", refreshlab.FormatReport(report))
	}
}

// TestRetryRecovery exercises a target that fails its first attempts and then
// recovers: it must stay unadvertised while failing, be retried every round
// and become active exactly when the policy allows.
func TestRetryRecovery(t *testing.T) {
	targets := refreshlab.BuildTargets(3, 0)

	targets[0].RecoverAfter = 3 // attempts 1 and 2 fail, attempt 3 succeeds
	targets[1].PersistentFailure = true
	targets[2].PersistentFailure = false

	lab, err := refreshlab.NewLab(targets)

	if err != nil {
		t.Fatalf("NewLab: %v", err)
	}

	defer lab.Close()

	ctx := context.Background()

	// Round 1: recovery target attempt 1 fails; persistent target fails.
	r1, err := lab.Round(ctx)

	if err != nil {
		t.Fatalf("round 1: %v", err)
	}

	if r1.Failed != 2 || r1.Succeeded != 1 {
		t.Fatalf("round 1: got succeeded=%d failed=%d, want 1/2", r1.Succeeded, r1.Failed)
	}

	hosts := lab.HostsHostnames()

	if hosts[targets[0].Host] || hosts[targets[1].Host] {
		t.Fatal("failed targets must not be advertised before success")
	}

	if lab.Aliases.IsHeld(targets[0].Alias) || lab.Aliases.IsHeld(targets[1].Alias) {
		t.Fatal("failed targets must not hold aliases after the round")
	}

	// Round 2: recovery target attempt 2 still fails.
	if _, err := lab.Round(ctx); err != nil {
		t.Fatalf("round 2: %v", err)
	}

	if lab.Forwarder.Attempts(targets[0].Alias) != 2 {
		t.Fatalf("recovery target attempts=%d, want 2", lab.Forwarder.Attempts(targets[0].Alias))
	}

	// Round 3: attempt 3 succeeds.
	r3, err := lab.Round(ctx)

	if err != nil {
		t.Fatalf("round 3: %v", err)
	}

	if r3.Failed != 1 || r3.Succeeded != 2 {
		t.Fatalf("round 3: got succeeded=%d failed=%d, want 2/1", r3.Succeeded, r3.Failed)
	}

	if !lab.HostsHostnames()[targets[0].Host] {
		t.Fatal("recovered target must be advertised after its successful retry")
	}

	if !lab.Aliases.IsHeld(targets[0].Alias) {
		t.Fatal("recovered target must hold its alias")
	}

	if lab.Forwarder.Attempts(targets[1].Alias) != 3 {
		t.Fatalf("persistent failure attempts=%d, want 3 (retried every round)", lab.Forwarder.Attempts(targets[1].Alias))
	}

	if err := lab.Registry.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if lab.Aliases.HeldCount() != 0 || len(lab.HostsSectionLines()) != 0 || lab.Forwarder.ActiveCount() != 0 {
		t.Fatalf("residue after close: aliases=%d hosts=%d forwards=%d",
			lab.Aliases.HeldCount(), len(lab.HostsSectionLines()), lab.Forwarder.ActiveCount())
	}

	if err := lab.Registry.Close(); err != nil {
		t.Fatalf("repeated Close must not error: %v", err)
	}
}
