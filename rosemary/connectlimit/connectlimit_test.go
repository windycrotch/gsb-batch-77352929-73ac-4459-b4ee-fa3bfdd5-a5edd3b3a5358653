package connectlimit

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fastConfig() Config {
	return Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 150 * time.Millisecond}
}

type acquireOutcome struct {
	l   *Lease
	err error
}

func TestDefaultConstants(t *testing.T) {
	if DefaultTargetLimit != 4 {
		t.Fatalf("DefaultTargetLimit = %d, want 4", DefaultTargetLimit)
	}
	if DefaultAgentLimit != 8 {
		t.Fatalf("DefaultAgentLimit = %d, want 8", DefaultAgentLimit)
	}
	if DefaultWaitTimeout != 3*time.Second {
		t.Fatalf("DefaultWaitTimeout = %v, want 3s", DefaultWaitTimeout)
	}
	if ConvergenceBudget != 2*time.Second {
		t.Fatalf("ConvergenceBudget = %v, want 2s", ConvergenceBudget)
	}
	c := DefaultConfig()
	if c.TargetLimit != 4 || c.AgentLimit != 8 || c.WaitTimeout != 3*time.Second {
		t.Fatalf("DefaultConfig() = %+v", c)
	}
}

func TestImmediateAdmitAndTargetCap(t *testing.T) {
	m := New(fastConfig())
	defer m.Shutdown()
	ctx := context.Background()

	leases := make([]*Lease, DefaultTargetLimit)
	for i := range leases {
		l, err := m.Acquire(ctx, "agent-1", "10.0.0.1", 80)
		if err != nil {
			t.Fatalf("acquire %d: %v", i, err)
		}
		leases[i] = l
	}
	snap := m.Snapshot()
	if snap.TotalActive != 4 {
		t.Fatalf("TotalActive = %d, want 4", snap.TotalActive)
	}

	start := time.Now()
	_, err := m.Acquire(ctx, "agent-1", "10.0.0.1", 80)
	elapsed := time.Since(start)
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("5th acquire err = %v, want ErrQueueTimeout", err)
	}
	if ErrorCode(err) != CodeQueueTimeout {
		t.Fatalf("error code = %q, want %q", ErrorCode(err), CodeQueueTimeout)
	}
	if elapsed < 120*time.Millisecond || elapsed > 1*time.Second {
		t.Fatalf("timeout wait = %v, want ~150ms", elapsed)
	}

	// Releasing one slot admits a queued waiter; here the timed-out request
	// already left the queue, so a fresh acquire succeeds immediately.
	leases[0].Release()
	l, err := m.Acquire(ctx, "agent-1", "10.0.0.1", 80)
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	l.Release()
	for _, l := range leases[1:] {
		l.Release()
	}
	if snap := m.Snapshot(); snap.TotalActive != 0 || snap.TotalWaiting != 0 {
		t.Fatalf("after release snapshot = %+v, want zero", snap)
	}
}

func TestAgentCapAcrossTargets(t *testing.T) {
	m := New(fastConfig())
	defer m.Shutdown()
	ctx := context.Background()

	var held []*Lease
	// 4 on target A, 4 on target B => agent total 8 (target caps allow it).
	for _, target := range []string{"a", "b"} {
		for i := 0; i < 4; i++ {
			l, err := m.Acquire(ctx, "agent-1", "10.0.0."+target, 80)
			if err != nil {
				t.Fatalf("hold %s/%d: %v", target, i, err)
			}
			held = append(held, l)
		}
	}
	snap := m.Snapshot()
	if snap.Agents["agent-1"].Active != 8 {
		t.Fatalf("agent active = %d, want 8", snap.Agents["agent-1"].Active)
	}

	// A third target is blocked by the AGENT cap even though its own target
	// scope is empty.
	_, err := m.Acquire(ctx, "agent-1", "10.0.0.c", 80)
	if !errors.Is(err, ErrQueueTimeout) {
		t.Fatalf("9th acquire err = %v, want timeout", err)
	}
	le := new(LimitError)
	if !errors.As(err, &le) || le.Scope != "agent+target" {
		t.Fatalf("expected typed LimitError, got %#v", err)
	}

	for _, l := range held {
		l.Release()
	}
	if snap := m.Snapshot(); snap.TotalActive != 0 {
		t.Fatalf("leak: active=%d after all releases", snap.TotalActive)
	}
}

func TestQueuedWaiterWokenByRelease(t *testing.T) {
	m := New(Config{TargetLimit: 2, AgentLimit: 4, WaitTimeout: 2 * time.Second})
	defer m.Shutdown()
	ctx := context.Background()

	h1, err := m.Acquire(ctx, "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := m.Acquire(ctx, "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}

	type outcome struct {
		l   *Lease
		err error
	}
	resCh := make(chan outcome, 1)
	go func() {
		l, err := m.Acquire(ctx, "a", "t", 1)
		resCh <- outcome{l, err}
	}()

	// Give the waiter time to enqueue.
	time.Sleep(100 * time.Millisecond)
	if snap := m.Snapshot(); snap.TotalWaiting != 1 {
		t.Fatalf("waiting = %d, want 1 (snap %+v)", snap.TotalWaiting, snap)
	}

	go func() {
		time.Sleep(100 * time.Millisecond)
		h1.Release()
	}()

	select {
	case r := <-resCh:
		if r.err != nil {
			t.Fatalf("queued acquire failed: %v", r.err)
		}
		r.l.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("queued waiter was not woken by release")
	}
	h2.Release()
	if snap := m.Snapshot(); snap.TotalActive != 0 || snap.TotalWaiting != 0 {
		t.Fatalf("snapshot after drain = %+v", snap)
	}
}

func TestContextCancelRemovesWaiter(t *testing.T) {
	m := New(Config{TargetLimit: 1, AgentLimit: 2, WaitTimeout: 5 * time.Second})
	defer m.Shutdown()

	h, err := m.Acquire(context.Background(), "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := m.Acquire(ctx, "a", "t", 1)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if ErrorCode(err) != CodeWaitCanceled {
			t.Fatalf("cancel err = %v code=%q", err, ErrorCode(err))
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled waiter did not return")
	}
	if snap := m.Snapshot(); snap.TotalWaiting != 0 {
		t.Fatalf("waiters leaked: %+v", snap)
	}
	h.Release()
}

func TestDoubleReleaseIsNoop(t *testing.T) {
	m := New(fastConfig())
	defer m.Shutdown()
	l, err := m.Acquire(context.Background(), "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}
	l.Release()
	l.Release()
	l.Release()
	if snap := m.Snapshot(); snap.TotalActive != 0 {
		t.Fatalf("active = %d after double release", snap.TotalActive)
	}
	// Release after manager shutdown must also be safe.
	m.Shutdown()
	l.Release()
}

func TestResetAgentFailsWaitersAndGenerationIsolation(t *testing.T) {
	m := New(Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 5 * time.Second})
	ctx := context.Background()

	// Four held leases on the old session.
	var oldLeases []*Lease
	for i := 0; i < 4; i++ {
		l, err := m.Acquire(ctx, "agent-x", "target", 80)
		if err != nil {
			t.Fatal(err)
		}
		oldLeases = append(oldLeases, l)
	}
	// Six queued waiters.
	errCh := make(chan error, 6)
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := m.Acquire(ctx, "agent-x", "target", 80)
			errCh <- err
		}()
	}
	time.Sleep(150 * time.Millisecond)

	start := time.Now()
	m.ResetAgent("agent-x")
	resetLatency := time.Since(start)
	if resetLatency > ConvergenceBudget {
		t.Fatalf("ResetAgent took %v > %v", resetLatency, ConvergenceBudget)
	}

	for i := 0; i < 6; i++ {
		select {
		case err := <-errCh:
			if ErrorCode(err) != CodeAgentGone {
				t.Fatalf("waiter err = %v code=%q", err, ErrorCode(err))
			}
		case <-time.After(ConvergenceBudget):
			t.Fatal("waiter not failed within convergence budget")
		}
	}
	wg.Wait()
	if snap := m.Snapshot(); snap.TotalActive != 0 || snap.TotalWaiting != 0 ||
		len(snap.Agents) != 0 {
		t.Fatalf("state after reset = %+v", snap)
	}

	// The old handlers finally unwind and release their stale leases. These
	// must not touch the new session's counters.
	for _, l := range oldLeases {
		l.Release()
	}

	// Agent reconnects reusing the same ID: fresh generation, full capacity.
	newLeases := make([]*Lease, 4)
	for i := range newLeases {
		l, err := m.Acquire(ctx, "agent-x", "target", 80)
		if err != nil {
			t.Fatalf("post-reconnect acquire %d: %v", i, err)
		}
		newLeases[i] = l
	}
	snap := m.Snapshot()
	if snap.Agents["agent-x"].Active != 4 {
		t.Fatalf("new session active = %d, want 4", snap.Agents["agent-x"].Active)
	}
	// Late release of an OLD lease again must not decrement new counters.
	oldLeases[0].Release()
	if snap := m.Snapshot(); snap.Agents["agent-x"].Active != 4 {
		t.Fatalf("stale release corrupted new counters: %+v", snap.Agents["agent-x"])
	}
	for _, l := range newLeases {
		l.Release()
	}
	if snap := m.Snapshot(); snap.TotalActive != 0 {
		t.Fatalf("post-reconnect drain leak: %+v", snap)
	}
}

func TestCancelTargetIsScopedAndImmediate(t *testing.T) {
	m := New(Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 5 * time.Second})
	ctx := context.Background()

	// Fill agent with 4 on doomed target + 4 on kept target.
	var doomed, kept []*Lease
	for i := 0; i < 4; i++ {
		l, err := m.Acquire(ctx, "agent-1", "doomed", 80)
		if err != nil {
			t.Fatal(err)
		}
		doomed = append(doomed, l)
	}
	for i := 0; i < 4; i++ {
		l, err := m.Acquire(ctx, "agent-1", "kept", 81)
		if err != nil {
			t.Fatal(err)
		}
		kept = append(kept, l)
	}

	doomedErrs := make(chan error, 5)
	for i := 0; i < 5; i++ {
		go func() {
			_, err := m.Acquire(ctx, "agent-1", "doomed", 80)
			doomedErrs <- err
		}()
	}
	keptWaiter := make(chan acquireOutcome, 1)
	go func() {
		l, err := m.Acquire(ctx, "agent-1", "kept", 81)
		keptWaiter <- acquireOutcome{l: l, err: err}
	}()
	time.Sleep(150 * time.Millisecond)

	// The abort channel is captured by an in-flight handler BEFORE teardown
	// (exactly as the production call sites do).
	abortCh := m.AbortCh("agent-1", "doomed", 80)

	start := time.Now()
	m.CancelTarget("agent-1", "doomed", 80)
	cancelLatency := time.Since(start)
	if cancelLatency > ConvergenceBudget {
		t.Fatalf("CancelTarget took %v", cancelLatency)
	}
	for i := 0; i < 5; i++ {
		select {
		case err := <-doomedErrs:
			if ErrorCode(err) != CodeTargetRemoved {
				t.Fatalf("doomed waiter err = %v", err)
			}
		case <-time.After(ConvergenceBudget):
			t.Fatal("doomed waiter not canceled in time")
		}
	}

	// The kept target's waiter is blocked by the kept target cap (4 held),
	// not by the cancellation; it must still be waiting (not failed).
	select {
	case out := <-keptWaiter:
		t.Fatalf("unrelated target waiter was resolved early: %+v", out)
	case <-time.After(150 * time.Millisecond):
	}

	// Simulate the doomed handlers unwinding after abort: their stale
	// releases must be no-ops against the cancelled scope.
	for _, l := range doomed {
		l.Release()
	}

	// Abort channel captured before cancellation is closed.
	select {
	case <-abortCh:
	case <-time.After(time.Second):
		t.Fatal("doomed abort channel not closed")
	}

	// Re-creating the forward on the same key admits immediately.
	reborn, err := m.Acquire(ctx, "agent-1", "doomed", 80)
	if err != nil {
		t.Fatalf("reborn target acquire: %v", err)
	}
	reborn.Release()

	// Free kept slots -> its queued waiter is admitted.
	for _, l := range kept {
		l.Release()
	}
	select {
	case out := <-keptWaiter:
		if out.err != nil {
			t.Fatalf("kept waiter after release: %v", out.err)
		}
		out.l.Release()
	case <-time.After(2 * time.Second):
		t.Fatal("kept waiter never admitted")
	}
	if snap := m.Snapshot(); snap.TotalActive != 0 || snap.TotalWaiting != 0 {
		t.Fatalf("leak after scoped cancel test: %+v", snap)
	}
}

func TestShutdownFailsEverythingAndRejectsNew(t *testing.T) {
	m := New(Config{TargetLimit: 2, AgentLimit: 4, WaitTimeout: 5 * time.Second})
	ctx := context.Background()

	// Fill the target cap so subsequent acquires really queue.
	h1, err := m.Acquire(ctx, "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}
	h2, err := m.Acquire(ctx, "a", "t", 1)
	if err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			_, err := m.Acquire(ctx, "a", "t", 1)
			errCh <- err
		}()
	}
	time.Sleep(100 * time.Millisecond)
	m.Shutdown()
	m.Shutdown() // idempotent

	for i := 0; i < 3; i++ {
		select {
		case err := <-errCh:
			if ErrorCode(err) != CodeClosed {
				t.Fatalf("waiter err = %v code=%q", err, ErrorCode(err))
			}
		case <-time.After(ConvergenceBudget):
			t.Fatal("shutdown did not fail waiters in time")
		}
	}
	_, err = m.Acquire(ctx, "a", "t", 1)
	if ErrorCode(err) != CodeClosed {
		t.Fatalf("acquire after shutdown err = %v", err)
	}
	h1.Release() // must be safe after shutdown
	h2.Release()
}

func TestConcurrentStressNoLeakOrOverrun(t *testing.T) {
	m := New(Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 250 * time.Millisecond})
	defer m.Shutdown()

	var admittedTotal atomic.Int64
	var maxAgentActive atomic.Int64
	var maxTargetActive atomic.Int64

	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			agentID := "agent-" + string(rune('a'+g%3))
			for i := 0; i < 200; i++ {
				host := "target-" + string(rune('0'+(i%5)))
				port := 80 + i%3
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				l, err := m.Acquire(ctx, agentID, host, port)
				cancel()
				if err != nil {
					// Timeouts/cancels are expected under contention; no other
					// error class is allowed.
					code := ErrorCode(err)
					if code != CodeQueueTimeout && code != CodeWaitCanceled {
						t.Errorf("unexpected acquire error: %v", err)
						return
					}
					continue
				}
				admittedTotal.Add(1)

				snap := m.Snapshot()
				if int64(snap.Agents[agentID].Active) > maxAgentActive.Load() {
					maxAgentActive.Store(int64(snap.Agents[agentID].Active))
				}
				key := TargetKey(agentID, host, port)
				if as, ok := snap.Agents[agentID].Targets[key]; ok {
					if int64(as.Active) > maxTargetActive.Load() {
						maxTargetActive.Store(int64(as.Active))
					}
					if as.Active > 4 {
						t.Errorf("target cap violated: %+v", as)
					}
				}
				if snap.Agents[agentID].Active > 8 {
					t.Errorf("agent cap violated: %+v", snap.Agents[agentID])
				}

				// Simulate establishment work with random short hold.
				if d := time.Duration((i*37)%9) * time.Millisecond; d > 0 {
					time.Sleep(d)
				}
				l.Release()
			}
		}(g)
	}
	wg.Wait()

	if maxTargetActive.Load() > 4 {
		t.Errorf("observed max target active %d > 4", maxTargetActive.Load())
	}
	if maxAgentActive.Load() > 8 {
		t.Errorf("observed max agent active %d > 8", maxAgentActive.Load())
	}
	snap := m.Snapshot()
	if snap.TotalActive != 0 || snap.TotalWaiting != 0 {
		t.Fatalf("quota leak after stress: %+v", snap)
	}
	t.Logf("admitted=%d maxAgentActive=%d maxTargetActive=%d",
		admittedTotal.Load(), maxAgentActive.Load(), maxTargetActive.Load())
}

func TestResetDuringStressNeverLeaks(t *testing.T) {
	m := New(Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 500 * time.Millisecond})

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			agentID := "agent-1"
			for {
				select {
				case <-stop:
					return
				default:
				}
				l, err := m.Acquire(context.Background(), agentID, "t", g%3)
				if err == nil {
					time.Sleep(time.Duration(g%5) * time.Millisecond)
					l.Release()
				}
			}
		}(g)
	}
	time.Sleep(300 * time.Millisecond)
	m.ResetAgent("agent-1")
	time.Sleep(200 * time.Millisecond)
	close(stop)
	wg.Wait()
	// All workers must have exited their acquire loops; the manager state for
	// the reset agent is empty. New traffic works on a fresh generation.
	snap := m.Snapshot()
	if len(snap.Agents) != 0 {
		t.Fatalf("agents remain after reset: %+v", snap.Agents)
	}
	l, err := m.Acquire(context.Background(), "agent-1", "t", 0)
	if err != nil {
		t.Fatalf("post-reset acquire failed: %v", err)
	}
	l.Release()
	m.Shutdown()
}
