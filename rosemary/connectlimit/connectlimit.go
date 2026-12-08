// Package connectlimit implements the bounded concurrent *connection
// establishment* limiter used by Rosemary's agent-facing proxy paths.
//
// The invariant it enforces:
//
//   - at most TargetLimit establishments for one (agentID, target host:port);
//   - at most AgentLimit establishments for one agent across all targets;
//   - when both scopes are saturated, new requests queue for at most
//     WaitTimeout and then receive a recognizable *LimitError;
//   - ResetAgent / CancelTarget / Shutdown immediately fail every waiting
//     request and invalidate every outstanding lease for the affected scope,
//     so teardown converges without waiting for dial timeouts;
//   - leases are idempotent to release and carry a per-agent generation, so a
//     late release from an old agent session can never decrement a reconnecting
//     session's counters (no quota leak across reconnects).
//
// The limiter only covers the establishment phase (acquire -> agent dial /
// connect_response -> release). Long-lived tunneled data connections do not
// hold a slot.
package connectlimit

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Tunable limits. These are the product requirements; Config exists only so
// tests and the verification harness can exercise timing/caps with short
// budgets.
const (
	// DefaultTargetLimit is the max concurrent establishments to one
	// agent->(host,port) target.
	DefaultTargetLimit = 4
	// DefaultAgentLimit is the max concurrent establishments per agent.
	DefaultAgentLimit = 8
	// DefaultWaitTimeout is how long a request may wait for a free slot.
	DefaultWaitTimeout = 3 * time.Second
	// ConvergenceBudget is the SLA for lifecycle teardown: waiters and leases
	// belonging to a torn-down scope must be cleared within this window.
	ConvergenceBudget = 2 * time.Second
)

// Stable, machine-recognizable error codes. Callers (HTTP/SOCKS/CLI/logs and
// the verification harness) match on these instead of parsing text.
const (
	CodeQueueTimeout  = "connect_queue_timeout"
	CodeAgentGone     = "connect_agent_unavailable"
	CodeTargetRemoved = "connect_forward_removed"
	CodeClosed        = "connect_server_shutdown"
	CodeWaitCanceled  = "connect_wait_canceled"
)

// Sentinel errors wrapped by *LimitError. Use errors.Is to classify.
var (
	ErrQueueTimeout  = errors.New("connect establishment queue timed out")
	ErrAgentGone     = errors.New("agent session is disconnected")
	ErrTargetRemoved = errors.New("port forward was deleted")
	ErrClosed        = errors.New("connect limiter is shutting down")
	ErrWaitCanceled  = errors.New("connect establishment wait canceled")
)

// Config configures a Manager. Zero values fall back to the defaults.
type Config struct {
	TargetLimit int
	AgentLimit  int
	WaitTimeout time.Duration
}

// DefaultConfig returns the production configuration (4 / 8 / 3s).
func DefaultConfig() Config {
	return Config{
		TargetLimit: DefaultTargetLimit,
		AgentLimit:  DefaultAgentLimit,
		WaitTimeout: DefaultWaitTimeout,
	}
}

func (c Config) normalized() Config {
	if c.TargetLimit <= 0 {
		c.TargetLimit = DefaultTargetLimit
	}
	if c.AgentLimit <= 0 {
		c.AgentLimit = DefaultAgentLimit
	}
	if c.WaitTimeout <= 0 {
		c.WaitTimeout = DefaultWaitTimeout
	}
	return c
}

// LimitError is the recognizable failure returned when establishment cannot
// be admitted within the wait budget or a lifecycle event cancels it.
type LimitError struct {
	// Code is one of the Code* constants.
	Code string
	// Cause is the wrapped sentinel (ErrQueueTimeout, ...).
	Cause error
	// AgentID the request was scoped to.
	AgentID string
	// Target is the human-readable host:port of the target.
	Target string
	// Scope describes which bound/teardown produced the error.
	Scope string
	// Wait is the queue budget that elapsed (for timeout errors).
	Wait time.Duration
}

func (e *LimitError) Error() string {
	if e == nil {
		return "connect limit error"
	}
	msg := fmt.Sprintf("connect throttled: code=%s agent=%s target=%s", e.Code, e.AgentID, e.Target)
	if e.Scope != "" {
		msg += " scope=" + e.Scope
	}
	if e.Cause != nil {
		msg += ": " + e.Cause.Error()
	}
	return msg
}

// Unwrap exposes the sentinel for errors.Is/As.
func (e *LimitError) Unwrap() error { return e.Cause }

// ErrorCode extracts the stable Code from an error (or "" if it is not a
// *LimitError).
func ErrorCode(err error) string {
	var le *LimitError
	if errors.As(err, &le) {
		return le.Code
	}
	return ""
}

// TargetKey builds the internal scope key for an agent+target pair.
// It is deliberately identical to the historical key format so state does not
// need migration.
func TargetKey(agentID, targetHost string, targetPort int) string {
	return fmt.Sprintf("%s\x00%s:%d", agentID, targetHost, targetPort)
}

// Lease represents one admitted establishment. Release is idempotent and
// safe to call from any goroutine; it must be called exactly once per lease
// (additional calls are no-ops).
type Lease struct {
	m        *Manager
	id       uint64
	agentID  string
	key      string
	gen      uint64
	abort    <-chan struct{} // closed when this lease's scope is torn down
	released atomic.Bool
}

// Abort returns a channel closed when the exact scope this lease belongs to
// is torn down (agent reset, target cancellation or manager shutdown). It is
// captured at admission time, so a teardown racing the caller's setup cannot
// be missed by a later lookup.
func (l *Lease) Abort() <-chan struct{} {
	if l == nil {
		return nil
	}
	return l.abort
}

// Release returns the slot to the manager and wakes queued waiters.
// It is a no-op after the first call or when the lease belongs to a
// torn-down/replaced agent generation.
func (l *Lease) Release() {
	if l == nil {
		return
	}
	if !l.released.CompareAndSwap(false, true) {
		return
	}
	l.m.releaseLease(l)
}

// AgentStats is a point-in-time view of one agent's counters.
type AgentStats struct {
	Active     int                    `json:"active"`
	Waiting    int                    `json:"waiting"`
	Generation uint64                 `json:"generation"`
	Targets    map[string]TargetStats `json:"targets"`
}

// TargetStats is a point-in-time view of one agent+target scope.
type TargetStats struct {
	Active  int `json:"active"`
	Waiting int `json:"waiting"`
}

// Snapshot is an immutable-ish copy of the manager's accounting for tests and
// diagnostics.
type Snapshot struct {
	Closed       bool                  `json:"closed"`
	TotalActive  int                   `json:"total_active"`
	TotalWaiting int                   `json:"total_waiting"`
	Agents       map[string]AgentStats `json:"agents"`
}

type agentState struct {
	id      string
	gen     uint64
	active  int
	leases  map[uint64]*Lease
	targets map[string]*targetState
	done    chan struct{} // closed when the agent session is torn down
}

type targetState struct {
	key    string
	active int
	leases map[uint64]*Lease
	done   chan struct{} // closed when this target or its agent is torn down
}

type waiter struct {
	id      uint64
	agentID string
	key     string
	ch      chan waitResult // buffered(1)
}

type waitResult struct {
	lease *Lease
	err   error
}

// Manager is the concurrency limiter. A zero Manager must not be used; use
// New.
type Manager struct {
	mu        sync.Mutex
	cfg       Config
	agents    map[string]*agentState
	waiters   []*waiter
	closed    bool
	nextLease uint64
	nextWait  uint64

	// neverClosed is returned by AbortCh when no state exists; it blocks
	// forever (select on it never fires).
	neverClosed chan struct{}
}

// New creates a Manager with the given config (zero values -> defaults).
func New(cfg Config) *Manager {
	return &Manager{
		cfg:         cfg.normalized(),
		agents:      make(map[string]*agentState),
		neverClosed: make(chan struct{}),
	}
}

// Config returns the normalized configuration in effect.
func (m *Manager) Config() Config { return m.cfg }

// Acquire admits one establishment for (agentID, host, port).
//
// If capacity is available the lease is returned immediately. Otherwise the
// call queues until a slot frees, the wait budget elapses (returns
// *LimitError with CodeQueueTimeout), ctx is canceled, or the scope is torn
// down (ResetAgent/CancelTarget/Shutdown).
//
// The caller MUST call Lease.Release once the establishment phase ends
// (success, failure, or abort) — typically via defer plus an early release
// right after the connect response.
func (m *Manager) Acquire(ctx context.Context, agentID, targetHost string, targetPort int) (*Lease, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	key := TargetKey(agentID, targetHost, targetPort)
	targetName := fmt.Sprintf("%s:%d", targetHost, targetPort)

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return nil, &LimitError{
			Code: CodeClosed, Cause: ErrClosed, AgentID: agentID,
			Target: targetName, Scope: "manager",
		}
	}
	if l := m.admitIfFitLocked(agentID, key); l != nil {
		m.mu.Unlock()
		return l, nil
	}

	w := &waiter{
		id:      m.nextWait + 1,
		agentID: agentID,
		key:     key,
		ch:      make(chan waitResult, 1),
	}
	m.nextWait++
	m.waiters = append(m.waiters, w)
	// Ensure state exists so teardown/AbortCh can reach this scope.
	m.getOrCreateAgentLocked(agentID)
	a := m.agents[agentID]
	m.getOrCreateTargetLocked(a, key)
	m.mu.Unlock()

	waitBudget := m.cfg.WaitTimeout
	if dl, ok := ctx.Deadline(); ok {
		if remaining := time.Until(dl); remaining < waitBudget {
			waitBudget = remaining
		}
	}
	if waitBudget < 0 {
		waitBudget = 0
	}
	timer := time.NewTimer(waitBudget)
	defer timer.Stop()

	select {
	case res := <-w.ch:
		if res.err != nil {
			return nil, m.classifyTeardownError(res.err, agentID, targetName)
		}
		return res.lease, nil
	case <-timer.C:
		// A pump may have admitted us concurrently with the deadline.
		if admitted := m.removeWaiter(w); admitted != nil {
			admitted.Release()
		}
		return nil, &LimitError{
			Code: CodeQueueTimeout, Cause: ErrQueueTimeout, AgentID: agentID,
			Target: targetName, Scope: "agent+target", Wait: m.cfg.WaitTimeout,
		}
	case <-ctx.Done():
		if admitted := m.removeWaiter(w); admitted != nil {
			admitted.Release()
		}
		return nil, &LimitError{
			Code: CodeWaitCanceled, Cause: ErrWaitCanceled, AgentID: agentID,
			Target: targetName, Scope: "caller",
		}
	}
}
func (m *Manager) classifyTeardownError(cause error, agentID, targetName string) error {
	switch {
	case errors.Is(cause, ErrAgentGone):
		return &LimitError{Code: CodeAgentGone, Cause: cause, AgentID: agentID, Target: targetName, Scope: "agent"}
	case errors.Is(cause, ErrTargetRemoved):
		return &LimitError{Code: CodeTargetRemoved, Cause: cause, AgentID: agentID, Target: targetName, Scope: "target"}
	case errors.Is(cause, ErrClosed):
		return &LimitError{Code: CodeClosed, Cause: cause, AgentID: agentID, Target: targetName, Scope: "manager"}
	default:
		return &LimitError{Code: "connect_failed", Cause: cause, AgentID: agentID, Target: targetName, Scope: "unknown"}
	}
}

// AbortCh returns a channel that is closed when the target scope (or its
// agent) is torn down. Handlers waiting for an agent connect_response select
// on it so a disconnect/forward-delete/shutdown ends the establishment wait
// immediately instead of blocking on the dial timeout. The returned channel
// is safe to select on after the lease has been released as well.
func (m *Manager) AbortCh(agentID, targetHost string, targetPort int) <-chan struct{} {
	key := TargetKey(agentID, targetHost, targetPort)
	m.mu.Lock()
	defer m.mu.Unlock()
	if a := m.agents[agentID]; a != nil {
		if t := a.targets[key]; t != nil {
			return t.done
		}
		return a.done
	}
	return m.neverClosed
}

// ResetAgent clears ALL establishment state for an agent — called when the
// agent's control session is cleaned up (disconnect, eviction). Every queued
// waiter fails with ErrAgentGone, every outstanding lease is invalidated
// (late Release is a no-op), and abort channels close. New Acquire calls for
// the same agentID (e.g. after an ID-reclaiming reconnect) start from zero
// counters. Convergence is synchronous: callers waiting on Acquire/AbortCh
// wake without polling.
func (m *Manager) ResetAgent(agentID string) {
	m.mu.Lock()
	a := m.agents[agentID]
	if a == nil {
		m.mu.Unlock()
		return
	}

	affected := make([]*waiter, 0)
	kept := m.waiters[:0]
	for _, w := range m.waiters {
		if w.agentID == agentID {
			affected = append(affected, w)
		} else {
			kept = append(kept, w)
		}
	}
	m.waiters = kept

	doneChans := make([]chan struct{}, 0, len(a.targets)+1)
	doneChans = append(doneChans, a.done)
	for _, t := range a.targets {
		doneChans = append(doneChans, t.done)
	}
	delete(m.agents, agentID)
	m.mu.Unlock()

	for _, ch := range doneChans {
		close(ch)
	}
	for _, w := range affected {
		w.ch <- waitResult{err: ErrAgentGone}
	}
}

// CancelTarget clears establishment state for one (agent,target) scope —
// called when a port forward pointing at that target is deleted. Queued
// waiters for the key fail with ErrTargetRemoved; outstanding leases for the
// key are invalidated and the agent's aggregate capacity is freed. Waiters
// for the same agent's other targets are pumped immediately. A subsequent
// Acquire for the same key (re-created forward) gets a fresh scope and is
// admitted according to the normal caps.
func (m *Manager) CancelTarget(agentID, targetHost string, targetPort int) {
	key := TargetKey(agentID, targetHost, targetPort)
	m.mu.Lock()
	a := m.agents[agentID]
	if a == nil {
		m.mu.Unlock()
		return
	}
	t := a.targets[key]
	if t == nil {
		m.mu.Unlock()
		return
	}

	affected := make([]*waiter, 0)
	kept := m.waiters[:0]
	for _, w := range m.waiters {
		if w.key == key {
			affected = append(affected, w)
		} else {
			kept = append(kept, w)
		}
	}
	m.waiters = kept

	// Invalidate active leases of this target and return their agent-level
	// capacity. Their owners' later Release calls hit the missing lease id.
	for id := range t.leases {
		delete(a.leases, id)
		a.active--
	}
	delete(a.targets, key)
	done := t.done
	m.mu.Unlock()

	close(done)
	for _, w := range affected {
		w.ch <- waitResult{err: ErrTargetRemoved}
	}

	m.mu.Lock()
	m.pumpLocked()
	// If this was the agent's only scope and nothing remains in flight or
	// queued, drop the empty agent shell too; the next Acquire (e.g. a
	// re-created forward) starts a fresh generation.
	if a := m.agents[agentID]; a != nil &&
		a.active == 0 && len(a.targets) == 0 && !m.hasWaitersForAgentLocked(agentID) {
		delete(m.agents, agentID)
	}
	m.mu.Unlock()
}

// Shutdown permanently closes the manager: all waiters fail with ErrClosed,
// all abort channels close, and every state is dropped. Subsequent Acquire
// calls return *LimitError(CodeClosed). Idempotent.
func (m *Manager) Shutdown() {
	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		return
	}
	m.closed = true
	affected := m.waiters
	m.waiters = nil

	doneChans := make([]chan struct{}, 0)
	for _, a := range m.agents {
		doneChans = append(doneChans, a.done)
		for _, t := range a.targets {
			doneChans = append(doneChans, t.done)
		}
	}
	m.agents = make(map[string]*agentState)
	m.mu.Unlock()

	for _, ch := range doneChans {
		close(ch)
	}
	for _, w := range affected {
		w.ch <- waitResult{err: ErrClosed}
	}
}

// Snapshot returns current counters. Safe for concurrent use.
func (m *Manager) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()

	snap := Snapshot{Closed: m.closed, Agents: make(map[string]AgentStats, len(m.agents))}
	waitingByKey := make(map[string]int)
	waitingByAgent := make(map[string]int)
	for _, w := range m.waiters {
		waitingByKey[w.key]++
		waitingByAgent[w.agentID]++
		snap.TotalWaiting++
	}
	for agentID, a := range m.agents {
		as := AgentStats{
			Active:     a.active,
			Waiting:    waitingByAgent[agentID],
			Generation: a.gen,
			Targets:    make(map[string]TargetStats, len(a.targets)),
		}
		snap.TotalActive += a.active
		for key, t := range a.targets {
			as.Targets[key] = TargetStats{Active: t.active, Waiting: waitingByKey[key]}
		}
		snap.Agents[agentID] = as
	}
	return snap
}

// ---- internals (callers must hold m.mu) ----

func (m *Manager) getOrCreateAgentLocked(agentID string) *agentState {
	a := m.agents[agentID]
	if a == nil {
		a = &agentState{
			id:      agentID,
			gen:     1,
			leases:  make(map[uint64]*Lease),
			targets: make(map[string]*targetState),
			done:    make(chan struct{}),
		}
		m.agents[agentID] = a
	}
	return a
}

func (m *Manager) getOrCreateTargetLocked(a *agentState, key string) *targetState {
	t := a.targets[key]
	if t == nil {
		t = &targetState{
			key:    key,
			leases: make(map[uint64]*Lease),
			done:   make(chan struct{}),
		}
		a.targets[key] = t
	}
	return t
}

func (m *Manager) fitsLocked(a *agentState, t *targetState) bool {
	return a.active < m.cfg.AgentLimit && t.active < m.cfg.TargetLimit
}

// admitIfFitLocked creates a lease when both scopes have capacity.
func (m *Manager) admitIfFitLocked(agentID, key string) *Lease {
	a := m.getOrCreateAgentLocked(agentID)
	t := m.getOrCreateTargetLocked(a, key)
	if !m.fitsLocked(a, t) {
		return nil
	}
	return m.newLeaseLocked(a, t)
}

func (m *Manager) newLeaseLocked(a *agentState, t *targetState) *Lease {
	m.nextLease++
	l := &Lease{
		m:       m,
		id:      m.nextLease,
		agentID: a.id,
		key:     t.key,
		gen:     a.gen,
		abort:   t.done,
	}
	a.active++
	t.active++
	a.leases[l.id] = l
	t.leases[l.id] = l
	return l
}

// pumpLocked admits as many queued waiters as current capacity allows.
// It is event-driven: every release/teardown that frees capacity calls it,
// so waiters are woken immediately instead of polling.
func (m *Manager) pumpLocked() {
	if len(m.waiters) == 0 {
		return
	}
	kept := m.waiters[:0]
	for _, w := range m.waiters {
		a := m.agents[w.agentID]
		if a == nil {
			// Teardown should have failed this waiter; drop defensively.
			continue
		}
		t := a.targets[w.key]
		if t == nil {
			m.getOrCreateTargetLocked(a, w.key)
			t = a.targets[w.key]
		}
		if m.fitsLocked(a, t) {
			l := m.newLeaseLocked(a, t)
			w.ch <- waitResult{lease: l} // buffered(1), never blocks
			// admitted: not kept in the queue
		} else {
			kept = append(kept, w)
		}
	}
	m.waiters = kept
}

// removeWaiter detaches a waiter from the queue (timeout/cancel path).
// If the waiter was already admitted by a concurrent pump, the admitted
// lease is returned so the caller can release it; otherwise nil. Empty
// scope maps left behind by the removed waiter are garbage-collected so a
// long-running server does not accumulate empty agent/target entries.
func (m *Manager) removeWaiter(w *waiter) *Lease {
	m.mu.Lock()
	defer m.mu.Unlock()
	for i, x := range m.waiters {
		if x == w {
			m.waiters = append(m.waiters[:i], m.waiters[i+1:]...)
			m.gcEmptyScopesLocked(w.agentID, w.key)
			return nil
		}
	}
	select {
	case res := <-w.ch:
		return res.lease
	default:
		return nil
	}
}

// gcEmptyScopesLocked removes a target state when it has no active leases
// and no waiters, and then the agent state when it too is empty.
func (m *Manager) gcEmptyScopesLocked(agentID, key string) {
	a := m.agents[agentID]
	if a == nil {
		return
	}
	if t := a.targets[key]; t != nil && t.active == 0 && !m.hasWaitersForLocked(key) {
		delete(a.targets, key)
	}
	if a.active == 0 && len(a.targets) == 0 && !m.hasWaitersForAgentLocked(agentID) {
		delete(m.agents, agentID)
	}
}

func (m *Manager) hasWaitersForAgentLocked(agentID string) bool {
	for _, w := range m.waiters {
		if w.agentID == agentID {
			return true
		}
	}
	return false
}

func (m *Manager) releaseLease(l *Lease) {
	m.mu.Lock()
	defer m.mu.Unlock()

	a := m.agents[l.agentID]
	if a == nil || a.gen != l.gen {
		// Agent was reset (or a newer generation owns the ID): this lease is
		// stale and must not touch current counters.
		return
	}
	if _, ok := a.leases[l.id]; !ok {
		// Already invalidated by CancelTarget/ResetAgent.
		return
	}
	delete(a.leases, l.id)
	a.active--

	if t := a.targets[l.key]; t != nil {
		delete(t.leases, l.id)
		t.active--
		if t.active == 0 && !m.hasWaitersForLocked(l.key) {
			delete(a.targets, l.key)
		}
	}
	if a.active == 0 && len(a.targets) == 0 {
		delete(m.agents, l.agentID)
	}
	m.pumpLocked()
}

func (m *Manager) hasWaitersForLocked(key string) bool {
	for _, w := range m.waiters {
		if w.key == key {
			return true
		}
	}
	return false
}
