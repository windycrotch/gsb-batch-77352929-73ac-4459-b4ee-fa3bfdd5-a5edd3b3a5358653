// Package lifecycle gives a process one observable, recoverable shutdown
// sequence for every kind of in-flight work: scheduled tasks and event batches
// alike.
//
// The problem it exists to solve is the uncoordinated exit. Without a single
// authority deciding when work may start and what may be called success, a
// process receiving its stop signal can leave tasks still writing in the
// background, batches logged as successful though only part of their records
// were delivered, and — on the next start — the same events processed twice.
// Each of those is a different symptom of one missing distinction: the
// difference between work that finished and work that was merely in progress
// when the signal arrived.
//
// The model is deliberately small:
//
//   - A Coordinator is the process-wide gate. Before shutdown it admits every
//     Start; after BeginShutdown it admits none and counts each refusal.
//   - Every accepted unit of work is Supervised through that gate and receives
//     a context that is cancelled exactly when its grace window ends.
//   - A unit that is still running when the grace ends does not get to decide
//     its own outcome: the coordinator moves it to Incomplete. Whatever the
//     worker goroutine reports afterwards cannot turn it back into Success.
//   - Pending work — rejected and unfinished units, and the individual failed
//     records inside a batch — is written to a durable pending store so a
//     restart can redeliver exactly what never reached Success.
//
// Nothing here starts goroutines on the caller's behalf and nothing here
// sleeps inside a lock. The time budgets the caller states are wall-clock
// budgets; the implementation only measures and records against them.
package lifecycle

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Outcome is the terminal state of one unit of work. These are the values the
// pending store, the metrics and the logs all share, so that "unfinished" can
// never be confused with "failed" or "succeeded".
type Outcome string

const (
	// OutcomeSuccess means the unit ran to completion and reported no error
	// before its grace window ended.
	OutcomeSuccess Outcome = "success"
	// OutcomeFailed means the unit ran to completion and reported an error.
	// A failed record is never marked successful, and it remains redeliverable.
	OutcomeFailed Outcome = "failed"
	// OutcomeCancelled means the unit observed its context being cancelled
	// because shutdown's grace window ended while it was running. It did not
	// finish; it is redelivered on restart.
	OutcomeCancelled Outcome = "cancelled"
	// OutcomeIncomplete means the unit was still running — or otherwise had not
	// reached a terminal result — when its grace window ended. This is the state
	// that replaces the old "logged success though still running": an unfinished
	// unit is recorded as unfinished, never as success.
	OutcomeIncomplete Outcome = "incomplete"
	// OutcomeRejected means the unit never started because shutdown had already
	// closed the gate. It is counted and it is redelivered on restart.
	OutcomeRejected Outcome = "rejected"
)

// IsTerminal reports whether the outcome is a state no further run can change
// for this attempt. Every outcome is terminal in that sense; the helper exists
// so callers read the intent rather than a bare switch.
func (o Outcome) IsTerminal() bool {
	switch o {
	case OutcomeSuccess, OutcomeFailed, OutcomeCancelled, OutcomeIncomplete, OutcomeRejected:
		return true
	default:
		return false
	}
}

// Redeliverable reports whether work with this outcome must be offered again
// after a restart. Only a genuinely successful unit is allowed to leave the
// redelivery set: an event ID that has not reached success is never treated as
// done and discarded.
func (o Outcome) Redeliverable() bool {
	return o != OutcomeSuccess
}

// DefaultGrace is the window in-flight work is given to finish once shutdown
// begins, when the caller does not state one. Five seconds matches the
// shutdown contract this package is built to keep.
const DefaultGrace = 5 * time.Second

// ErrShuttingDown is wrapped into the error a rejected Start returns and into
// the context cause of a cancelled unit. Callers can errors.Is it to tell a
// shutdown refusal apart from every other refusal.
var ErrShuttingDown = errors.New("lifecycle: shutdown in progress; new work is not accepted")

// Snapshot is one point-in-time view of what the coordinator is holding. It is
// a value copy: keeping it cannot hold any internal lock.
type Snapshot struct {
	ShuttingDown bool
	StartedAt    time.Time
	SignalAt     time.Time
	Grace        time.Duration
	Active       int
	Accepted     int64
	Rejected     int64
	Completed    int64
	ByOutcome    map[Outcome]int64
}

// UnitRecord is the durable, observable record of one unit of work — one
// scheduled run or one delivered batch.
type UnitRecord struct {
	// Kind names the family of work, e.g. "worker" or "batch", so a pending file
	// holding both can still be read back by each side.
	Kind string `json:"kind"`
	// Name identifies the worker or consumer the unit belongs to.
	Name string `json:"name"`
	// Attempt is the unit's own identifier within its kind, unique for the
	// process. Together with Name it lets logs join a start to its end.
	Attempt int64   `json:"attempt"`
	Outcome Outcome `json:"outcome"`
	// StartedAt and EndedAt bracket the run. EndedAt is zero until the unit is
	// terminal, which is itself observable: a unit past grace with no EndedAt is
	// precisely the "still writing in the background" case, and it is reported
	// as incomplete rather than allowed to stand.
	StartedAt time.Time `json:"started_at"`
	EndedAt   time.Time `json:"ended_at,omitempty"`
	// Detail carries an error message when there is one. It never carries the
	// payload; the payload is what the pending store keeps by reference.
	Detail string `json:"detail,omitempty"`
}

// Coordinator is the process-wide gate and bookkeeper for in-flight work.
//
// A Coordinator is safe for concurrent use. Its zero value is not usable;
// construct one with New.
type Coordinator struct {
	now func() time.Time

	mu        sync.Mutex
	shutting  bool
	startedAt time.Time
	signalAt  time.Time
	grace     time.Duration
	active    map[int64]*unit
	// closed holds units endGrace moved to a terminal state before their own
	// goroutine reported. They are out of ActiveCount, but their frozen record
	// is kept so the late Complete call can return the outcome the grace fixed
	// rather than an empty one.
	closed      map[int64]*unit
	nextAttempt int64

	accepted  int64
	rejected  int64
	finished  int64
	byOutcome map[Outcome]int64

	// cancels holds the cancel function of every active unit's grace context, so
	// that ending the grace can cancel all of them at once without scanning
	// goroutines.
	cancels map[int64]context.CancelFunc

	store   PendingStore
	onEvent func(UnitRecord)

	// notifying counts terminal records whose observer callback and durable
	// write have been scheduled (the unit has left active) but not yet
	// delivered. It is incremented under the same lock that removes the unit
	// from active, and decremented once delivery finishes. WaitForTerminal
	// requires both active==0 and notifying==0, so a unit can never make the
	// drain look finished in the gap between leaving the map and its terminal
	// event being observed. A wait group is deliberately avoided: polling it
	// with a fresh Wait on each tick races the next Add and panics.
	notifying int
}

// beginDelivery is called while c.mu is held at the point a unit leaves the
// active (or rejected) set. It reserves one in-flight notification.
func (c *Coordinator) beginDelivery() {
	c.notifying++
}

// deliver performs one terminal record's durable write and observer callback,
// then releases the reservation beginDelivery made. The write and callback run
// outside the lock so a slow observer or store cannot block admission; the
// reservation is what keeps WaitForTerminal honest meanwhile. The reservation
// is released with defer so a panicking observer cannot wedge the drain by
// leaving notifying permanently positive.
func (c *Coordinator) deliver(rec UnitRecord) {
	defer func() {
		c.mu.Lock()
		c.notifying--
		c.mu.Unlock()
		if r := recover(); r != nil {
			// A bad observer must not take shutdown down. The unit is already
			// terminal and counted; only the side-effect failed.
			_ = r
		}
	}()
	c.persist(rec)
	c.emit(rec)
}

// Option configures a Coordinator.
type Option func(*Coordinator)

// WithClock supplies the clock tests pin. Production code leaves this unset.
func WithClock(now func() time.Time) Option {
	return func(c *Coordinator) { c.now = now }
}

// WithGrace sets the window in-flight work is given after BeginShutdown. A
// non-positive value falls back to DefaultGrace.
func WithGrace(grace time.Duration) Option {
	return func(c *Coordinator) {
		if grace > 0 {
			c.grace = grace
		}
	}
}

// WithPendingStore attaches durable storage for rejected and unfinished work.
// Without one the coordinator still counts and logs; with one the work
// survives the process and can be redelivered after restart.
func WithPendingStore(store PendingStore) Option {
	return func(c *Coordinator) { c.store = store }
}

// WithEventObserver receives every terminal UnitRecord exactly once. It is how
// metrics and structured logs plug in without the coordinator depending on
// either. Observers must not block: they run while the finishing unit holds no
// coordinator lock, but a slow observer still delays that unit's caller.
func WithEventObserver(fn func(UnitRecord)) Option {
	return func(c *Coordinator) { c.onEvent = fn }
}

// New builds a Coordinator.
func New(opts ...Option) *Coordinator {
	c := &Coordinator{
		now:       time.Now,
		grace:     DefaultGrace,
		active:    make(map[int64]*unit),
		closed:    make(map[int64]*unit),
		cancels:   make(map[int64]context.CancelFunc),
		byOutcome: make(map[Outcome]int64),
	}
	for _, opt := range opts {
		opt(c)
	}
	c.startedAt = c.now()
	return c
}

// unit is the coordinator's internal view of one running piece of work.
type unit struct {
	record  UnitRecord
	ended   bool
	endedAt time.Time
}

// ShuttingDown reports whether the gate has closed.
func (c *Coordinator) ShuttingDown() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.shutting
}

// RejectedCount is how many Start calls were refused after shutdown began. It
// is the "rejection count" the shutdown contract requires.
func (c *Coordinator) RejectedCount() int64 {
	return atomic.LoadInt64(&c.rejected)
}

// AcceptedCount is how many units were admitted and therefore supervised.
func (c *Coordinator) AcceptedCount() int64 {
	return atomic.LoadInt64(&c.accepted)
}

// BeginShutdown closes the gate: every subsequent Start is rejected and
// counted, and the grace window for already-running work begins now. Calling
// it more than once is harmless — the first signal's timestamp and grace are
// kept, because re-arming the window would let a stuck process outlive its
// stated budget.
//
// It does not wait. WaitForTerminal performs the wait; splitting the two lets
// a caller stop accepting HTTP traffic before it starts draining workers.
func (c *Coordinator) BeginShutdown() {
	c.mu.Lock()
	if c.shutting {
		c.mu.Unlock()
		return
	}
	c.shutting = true
	c.signalAt = c.now()
	active := make([]int64, 0, len(c.active))
	for id := range c.active {
		active = append(active, id)
	}
	c.mu.Unlock()

	// Cancellation is scheduled rather than performed inline so BeginShutdown
	// returns immediately: the gate closing and the grace ending are distinct
	// instants, and the 8-second process budget counts on the gate being free
	// of any per-unit work. The timer also marks units still alive at the
	// deadline as incomplete, which is what keeps an unfinished unit from ever
	// standing as success.
	time.AfterFunc(c.grace, func() { c.endGrace(active) })
}

// endGrace cancels every unit that was active when shutdown began and records
// the ones still running as incomplete. Units that finished within the grace
// are left untouched.
func (c *Coordinator) endGrace(ids []int64) {
	// Notifications are tracked by the notifying counter and run after the lock
	// is released; the counter keeps WaitForTerminal from declaring the drain
	// finished before they have run.
	var overdue []UnitRecord

	c.mu.Lock()
	for _, id := range ids {
		u, ok := c.active[id]
		if !ok || u.ended {
			continue
		}
		// Still running at the deadline. The outcome is fixed here, before the
		// worker notices. Whatever its goroutine returns later, Complete sees an
		// already-terminal unit and cannot downgrade it to success.
		u.ended = true
		u.endedAt = c.now()
		u.record.Outcome = OutcomeIncomplete
		u.record.EndedAt = u.endedAt
		c.finished++
		c.byOutcome[OutcomeIncomplete]++
		cancel := c.cancels[id]
		delete(c.active, id)
		delete(c.cancels, id)
		c.closed[id] = u
		if cancel != nil {
			cancel()
		}
		c.beginDelivery()
		overdue = append(overdue, u.record)
	}
	c.mu.Unlock()

	for _, rec := range overdue {
		c.deliver(rec)
	}
}

// Start attempts to admit one unit of work. On success the returned context is
// cancelled when the grace window ends (or, before shutdown, only when the
// returned cancel is called), and the caller MUST eventually call Complete
// with the unit id and its error. On shutdown the call returns a zero id, a
// cancelled context and an error wrapping ErrShuttingDown, and increments the
// rejection count.
//
// kind and name are recorded, not interpreted. Rejected starts are also
// durably recorded when a pending store is attached, since a batch refused at
// the gate must be redelivered rather than dropped.
func (c *Coordinator) Start(parent context.Context, kind, name string) (id int64, ctx context.Context, cancel context.CancelFunc, err error) {
	c.mu.Lock()
	if c.shutting {
		attempt := c.nextAttempt
		c.nextAttempt++
		rec := UnitRecord{
			Kind:      kind,
			Name:      name,
			Attempt:   attempt,
			Outcome:   OutcomeRejected,
			StartedAt: c.now(),
			EndedAt:   c.now(),
			Detail:    ErrShuttingDown.Error(),
		}
		c.beginDelivery()
		c.mu.Unlock()

		atomic.AddInt64(&c.rejected, 1)
		c.deliver(rec)

		ctx, cancel := context.WithCancel(parent)
		cancel()
		return 0, ctx, cancel, ErrShuttingDown
	}

	c.nextAttempt++
	id = c.nextAttempt
	atomic.AddInt64(&c.accepted, 1)

	ctx, cancel = context.WithCancel(parent)
	rec := UnitRecord{
		Kind:      kind,
		Name:      name,
		Attempt:   id,
		StartedAt: c.now(),
	}
	c.active[id] = &unit{record: rec}
	c.cancels[id] = cancel
	c.mu.Unlock()

	return id, ctx, cancel, nil
}

// Complete records the terminal outcome of a unit Start admitted. The error is
// mapped to Failed or Success; a context error maps to Cancelled, because the
// worker only sees that context after the grace window ended.
//
// If the unit was already closed by endGrace, its recorded outcome stands:
// this call cannot turn an incomplete unit into a success. The cancel Start
// returned should still be called; it is idempotent.
func (c *Coordinator) Complete(id int64, err error) UnitRecord {
	return c.complete(id, err, false)
}

// MarkIncomplete closes a unit as incomplete explicitly — for a worker that
// finished its budget without finishing its work and wants that recorded
// honestly rather than as success.
func (c *Coordinator) MarkIncomplete(id int64, detail string) UnitRecord {
	return c.complete(id, errors.New(detail), true)
}

func (c *Coordinator) complete(id int64, err error, forceIncomplete bool) UnitRecord {
	c.mu.Lock()
	if u, ok := c.closed[id]; ok {
		// endGrace already fixed the outcome. Hand the frozen record back
		// without touching the counters a second time, and drop it so a long
		// process cannot accumulate every straggler it ever had.
		rec := u.record
		delete(c.closed, id)
		c.mu.Unlock()
		return rec
	}
	u, ok := c.active[id]
	if !ok {
		// Defensive: a double Complete has no unit to close. Returning an empty
		// record rather than panicking, because shutdown code paths must not
		// panic. The supervisor wrapper guarantees this does not happen in
		// normal use.
		c.mu.Unlock()
		return UnitRecord{}
	}

	u.ended = true
	u.endedAt = c.now()
	u.record.EndedAt = u.endedAt
	delete(c.cancels, id)

	switch {
	case forceIncomplete:
		u.record.Outcome = OutcomeIncomplete
	case errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded):
		u.record.Outcome = OutcomeCancelled
	case err != nil:
		u.record.Outcome = OutcomeFailed
	default:
		u.record.Outcome = OutcomeSuccess
	}
	if err != nil {
		u.record.Detail = err.Error()
	}
	c.finished++
	c.byOutcome[u.record.Outcome]++
	rec := u.record
	delete(c.active, id)
	c.beginDelivery()
	c.mu.Unlock()

	c.deliver(rec)
	return rec
}

// ActiveCount reports how many admitted units have not yet reached a terminal
// state.
func (c *Coordinator) ActiveCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active)
}

// settled reports whether every unit has left the active set and every
// terminal notification has been delivered. Both counters are read under the
// same lock so they form one consistent snapshot — reading them separately
// would reintroduce the gap this counter exists to close.
func (c *Coordinator) settled() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.active) == 0 && c.notifying == 0
}

// WaitForTerminal blocks until every admitted unit is terminal — completed,
// cancelled or marked incomplete — and every terminal notification (observer
// callback and durable write) has been delivered, or the timeout elapses. It
// returns true when the drain actually completed. Because endGrace closes
// every straggler at the grace deadline, a timeout at or past the grace should
// only fire when the runtime cannot schedule goroutines at all.
func (c *Coordinator) WaitForTerminal(timeout time.Duration) bool {
	deadline := c.now().Add(timeout)
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		if c.settled() {
			return true
		}
		if !c.now().Before(deadline) {
			return false
		}
		<-ticker.C
	}
}

// Snapshot returns a point-in-time copy of the coordinator's counters.
func (c *Coordinator) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	by := make(map[Outcome]int64, len(c.byOutcome))
	for k, v := range c.byOutcome {
		by[k] = v
	}
	return Snapshot{
		ShuttingDown: c.shutting,
		StartedAt:    c.startedAt,
		SignalAt:     c.signalAt,
		Grace:        c.grace,
		Active:       len(c.active),
		Accepted:     atomic.LoadInt64(&c.accepted),
		Rejected:     atomic.LoadInt64(&c.rejected),
		Completed:    c.finished,
		ByOutcome:    by,
	}
}

func (c *Coordinator) emit(rec UnitRecord) {
	if c.onEvent != nil {
		c.onEvent(rec)
	}
}

// persist records redeliverable outcomes durably. Success is deliberately not
// written: the pending store holds only what still needs another attempt, so
// it stays small and its replay set means exactly one thing.
func (c *Coordinator) persist(rec UnitRecord) {
	if c.store == nil || !rec.Outcome.Redeliverable() {
		return
	}
	// A store error must not change the in-memory outcome. It is surfaced
	// through the observer path by the store implementation's own logging; here
	// the write is best effort so a full disk cannot wedge the drain.
	_ = c.store.Save(rec)
}
