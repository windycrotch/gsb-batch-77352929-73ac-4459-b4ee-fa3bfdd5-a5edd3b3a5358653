package dualchannel

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// ErrReconnectBusy is returned (or reported via TriggerResult.Skipped) when a
// reconnect for the same account is already in progress. The caller must
// return directly instead of starting another connection.
var ErrReconnectBusy = errors.New("dualchannel: reconnect already in progress")

// Epoch is a monotonic connection-generation counter. Every new connection
// cycle calls Next; callbacks capture the epoch they were created with and
// are fenced by the Merger (and by the Supervisor) against stale generations.
type Epoch struct {
	n atomic.Uint64
}

// Next increments and returns the new epoch (first call returns 1).
func (e *Epoch) Next() uint64 { return e.n.Add(1) }

// Current returns the latest epoch without incrementing.
func (e *Epoch) Current() uint64 { return e.n.Load() }

// WorkerGroup tracks background goroutines spawned by a reconnect run so that
// cancellation can wait for all of them to exit. This guarantees a cancelled
// reconnect leaves no background coroutine that can still write state.
type WorkerGroup struct {
	wg sync.WaitGroup
}

// Add registers a goroutine about to start.
func (g *WorkerGroup) Add(n int) { g.wg.Add(n) }

// Done marks one tracked goroutine finished.
func (g *WorkerGroup) Done() { g.wg.Done() }

// Go runs fn in a tracked goroutine.
func (g *WorkerGroup) Go(fn func()) {
	g.wg.Add(1)
	go func() {
		defer g.wg.Done()
		fn()
	}()
}

// Wait blocks until all tracked goroutines exit.
func (g *WorkerGroup) Wait() { g.wg.Wait() }

// WaitTimeout waits for all tracked goroutines or until d elapses. Returns
// false if the timeout expired with workers still running (a leak).
func (g *WorkerGroup) WaitTimeout(d time.Duration) bool {
	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-done:
		return true
	case <-t.C:
		return false
	}
}

// TriggerResult describes a ReconnectGate.Trigger call.
type TriggerResult struct {
	// Won is true when this call acquired the single-flight slot and runs the
	// reconnect.
	Won bool
	// RunID identifies the winning run (0 for skipped calls).
	RunID uint64
	// Epoch is the connection epoch assigned to the winning run.
	Epoch uint64
}

// ReconnectGate enforces mutual exclusion for reconnect attempts of one
// account: concurrent triggers result in exactly one effective run; all
// others return immediately with Won=false.
//
// The winning run owns a cancellable context and a WorkerGroup. Cancel cancels
// the run context and (optionally) waits for tracked background workers to
// exit, so a cancelled reconnect cannot leave coroutines writing state.
type ReconnectGate struct {
	mu       sync.Mutex
	running  bool
	runID    uint64
	epoch    *Epoch
	ctx      context.Context
	cancel   context.CancelFunc
	workers  *WorkerGroup
	activeID uint64

	// stats for acceptance assertions
	triggers atomic.Int64
	wins     atomic.Int64
	skips    atomic.Int64
	cancels  atomic.Int64
}

// NewReconnectGate creates a gate backed by the given epoch counter (a fresh
// Epoch is created if nil).
func NewReconnectGate(epoch *Epoch) *ReconnectGate {
	if epoch == nil {
		epoch = &Epoch{}
	}
	return &ReconnectGate{epoch: epoch}
}

// Triggers returns the total number of Trigger calls.
func (g *ReconnectGate) Triggers() int64 { return g.triggers.Load() }

// Wins returns the number of triggers that became the effective run.
func (g *ReconnectGate) Wins() int64 { return g.wins.Load() }

// Skips returns the number of concurrent triggers rejected because a run was
// already active.
func (g *ReconnectGate) Skips() int64 { return g.skips.Load() }

// Cancels returns the number of Cancel calls.
func (g *ReconnectGate) Cancels() int64 { return g.cancels.Load() }

// IsRunning reports whether a reconnect run is currently active.
func (g *ReconnectGate) IsRunning() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.running
}

// ActiveRunID returns the id of the active run (0 when none).
func (g *ReconnectGate) ActiveRunID() uint64 {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.activeID
}

// Trigger attempts to start a reconnect. If a run is already active the call
// returns immediately with Won=false and no work is scheduled. On success the
// caller must invoke the returned Run's Finish when the reconnect completes
// (or defer it).
func (g *ReconnectGate) Trigger(parent context.Context) TriggerResult {
	g.triggers.Add(1)
	g.mu.Lock()
	if g.running {
		g.mu.Unlock()
		g.skips.Add(1)
		return TriggerResult{}
	}
	g.running = true
	g.runID++
	runID := g.runID
	epoch := g.epoch.Next()
	ctx, cancel := context.WithCancel(parent)
	wg := &WorkerGroup{}
	g.ctx = ctx
	g.cancel = cancel
	g.workers = wg
	g.activeID = runID
	g.mu.Unlock()
	g.wins.Add(1)
	return TriggerResult{Won: true, RunID: runID, Epoch: epoch}
}

// RunContext returns the cancellable context of the active run. It returns
// context.Background if no run is active.
func (g *ReconnectGate) RunContext() context.Context {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.ctx == nil {
		return context.Background()
	}
	return g.ctx
}

// Workers returns the WorkerGroup of the active run (nil if none).
func (g *ReconnectGate) Workers() *WorkerGroup {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.workers
}

// Cancel cancels the active run context. If wait is true it then waits up to
// timeout for all tracked workers to exit; it returns true when all workers
// drained (no leaked goroutines). Cancel is safe to call when no run is active.
func (g *ReconnectGate) Cancel(wait bool, timeout time.Duration) bool {
	g.cancels.Add(1)
	g.mu.Lock()
	cancel := g.cancel
	wg := g.workers
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if !wait || wg == nil {
		return true
	}
	return wg.WaitTimeout(timeout)
}

// Finish marks the active run complete and releases the slot so a later
// Trigger can win. It also cancels the run context to release resources.
// Finish is idempotent for the current run via runID checks.
func (g *ReconnectGate) Finish(runID uint64) {
	g.mu.Lock()
	if g.activeID != runID {
		g.mu.Unlock()
		return
	}
	cancel := g.cancel
	g.running = false
	g.cancel = nil
	g.ctx = nil
	g.workers = nil
	g.activeID = 0
	g.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
