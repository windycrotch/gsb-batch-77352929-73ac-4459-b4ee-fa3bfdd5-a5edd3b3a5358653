package main

import (
	"strings"
	"testing"
	"time"

	"github.com/blue0x1/rosemary/rosemary/connectlimit"
)

// waitForWaiting polls the global manager until the given agent/target has
// at least wantWait waiters (or the timeout elapses).
func waitForWaiting(t *testing.T, agent, target string, port int, wantWait int) {
	t.Helper()
	key := connectTargetKey(agent, target, port)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		snap := connectLimitManager.Snapshot()
		if a, ok := snap.Agents[agent]; ok {
			if ts, ok := a.Targets[key]; ok && ts.Waiting >= wantWait {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %d waiter(s) on %s", wantWait, key)
}

// This file exercises the production facade in connect_slots.go that every
// forwarding call site uses. The core timing/cap semantics are tested
// exhaustively in package connectlimit; here we verify the wiring contract
// (signature, stable codes, agent/target teardown hooks and idempotent
// release) against the process-wide manager.

func TestConnectSlotConstantsMatchRequirements(t *testing.T) {
	if maxTargetConnectDials != 4 {
		t.Fatalf("maxTargetConnectDials=%d, want 4", maxTargetConnectDials)
	}
	if maxAgentConnectDials != 8 {
		t.Fatalf("maxAgentConnectDials=%d, want 8", maxAgentConnectDials)
	}
	if connectQueueWait != 3*time.Second {
		t.Fatalf("connectQueueWait=%v, want 3s", connectQueueWait)
	}
	if connectConvergeBudget != 2*time.Second {
		t.Fatalf("connectConvergeBudget=%v, want 2s", connectConvergeBudget)
	}
	if connectLimitManager.Config().WaitTimeout != 3*time.Second {
		t.Fatalf("global manager wait=%v", connectLimitManager.Config().WaitTimeout)
	}
}

func TestAcquireReleaseFacadeHappyPath(t *testing.T) {
	release, _, err := acquireConnectSlot("test-facade-agent", "127.0.0.1", 18080)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	snap := connectLimitManager.Snapshot()
	if snap.Agents["test-facade-agent"].Active != 1 {
		t.Fatalf("active=%+v", snap.Agents["test-facade-agent"])
	}
	// Idempotent release (calling twice must not double-free).
	release()
	release()
	snap = connectLimitManager.Snapshot()
	if snap.TotalActive != 0 {
		t.Fatalf("active after release=%+v", snap)
	}
}

func TestReleaseConnectSlotsForAgentUnblocksWaiters(t *testing.T) {
	const agent = "test-facade-disconnect"
	// Fill the per-target cap with four leases.
	var holders []func()
	for i := 0; i < 4; i++ {
		rel, _, err := acquireConnectSlot(agent, "10.9.9.9", 80)
		if err != nil {
			t.Fatalf("holder %d: %v", i, err)
		}
		holders = append(holders, rel)
	}

	errCh := make(chan error, 1)
	go func() {
		_, _, err := acquireConnectSlot(agent, "10.9.9.9", 80)
		errCh <- err
	}()
	waitForWaiting(t, agent, "10.9.9.9", 80, 1)

	start := time.Now()
	releaseConnectSlotsForAgent(agent) // same hook cleanupAgentConn invokes
	elapsed := time.Since(start)
	if elapsed > connectConvergeBudget {
		t.Fatalf("releaseConnectSlotsForAgent took %v", elapsed)
	}

	select {
	case err := <-errCh:
		if connectLimitErrorCode(err) != connectlimit.CodeAgentGone {
			t.Fatalf("waiter err=%v code=%q", err, connectLimitErrorCode(err))
		}
		if !strings.Contains(err.Error(), connectlimit.CodeAgentGone) {
			t.Fatalf("error text should carry stable code: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("queued waiter not released on agent disconnect")
	}

	// Old holders unwinding later must be harmless (stale generation).
	for _, rel := range holders {
		rel()
	}
	if snap := connectLimitManager.Snapshot(); len(snap.Agents) != 0 || snap.TotalActive != 0 {
		t.Fatalf("state after agent release = %+v", snap)
	}

	// Reconnect reusing the same agent ID: capacity is fully available.
	rel, _, err := acquireConnectSlot(agent, "10.9.9.9", 80)
	if err != nil {
		t.Fatalf("post-reconnect acquire: %v", err)
	}
	rel()
}

func TestCancelConnectSlotsForTargetScoped(t *testing.T) {
	const agent = "test-facade-forward-del"
	// Fill the doomed target's cap so the next request actually queues.
	var relDoomedHolders []func()
	for i := 0; i < 4; i++ {
		rel, _, err := acquireConnectSlot(agent, "target-old", 80)
		if err != nil {
			t.Fatal(err)
		}
		relDoomedHolders = append(relDoomedHolders, rel)
	}
	relKept, _, err := acquireConnectSlot(agent, "target-other", 81)
	if err != nil {
		t.Fatal(err)
	}

	errCh := make(chan error, 1)
	go func() {
		_, _, err := acquireConnectSlot(agent, "target-old", 80)
		errCh <- err
	}()
	waitForWaiting(t, agent, "target-old", 80, 1)

	cancelConnectSlotsForTarget(agent, "target-old", 80)
	select {
	case err := <-errCh:
		if connectLimitErrorCode(err) != connectlimit.CodeTargetRemoved {
			t.Fatalf("err=%v code=%q", err, connectLimitErrorCode(err))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("target waiter not cancelled")
	}

	// The unrelated target lease is untouched.
	snap := connectLimitManager.Snapshot()
	other := snap.Agents[agent].Targets[connectTargetKey(agent, "target-other", 81)]
	if other.Active != 1 {
		t.Fatalf("unrelated target affected: %+v", snap.Agents[agent])
	}
	for _, rel := range relDoomedHolders {
		rel() // stale invalidated releases must be no-ops
	}
	relKept()
}

func TestConnectSlotAbortChClosesOnAgentReset(t *testing.T) {
	const agent = "test-facade-abort"
	rel, abortCh, err := acquireConnectSlot(agent, "target-abort", 80)
	if err != nil {
		t.Fatal(err)
	}
	releaseConnectSlotsForAgent(agent)
	select {
	case <-abortCh:
	case <-time.After(2 * time.Second):
		t.Fatal("abort channel did not close on agent reset")
	}
	rel()
}
