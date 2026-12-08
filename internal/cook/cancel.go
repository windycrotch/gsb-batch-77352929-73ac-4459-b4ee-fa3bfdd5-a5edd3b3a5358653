package cook

import (
	"errors"
	"sync"
)

// ErrJobCancelled is returned by CookRecipeEnvelope when the recipe was
// stopped by an explicit cancel request rather than completing or timing out.
var ErrJobCancelled = errors.New("job cancelled")

// CancelAck is the sprout-side response to a cancel request. It travels
// back over the NATS request/reply subject grlx.sprouts.<id>.cancel.
type CancelAck struct {
	// Acknowledged is false only when the sprout does not know the JID at
	// all (e.g. the job ran on a different sprout, or it aged out).
	Acknowledged bool `json:"acknowledged"`
	// JobID echoes the cancelled job identifier.
	JobID string `json:"jid"`
	// Cancelled is true when this request actually triggered the job's
	// cancel function. Duplicate requests for the same job get false.
	Cancelled bool `json:"cancelled"`
	// Terminal is true when the job had already reached a terminal state
	// (completed, failed, timed out, or cancelled) before the request.
	Terminal bool `json:"terminal"`
	// WasCancelled records whether the terminal job had been cancelled.
	WasCancelled bool `json:"was_cancelled,omitempty"`
	// Reason carries a human-readable explanation for no-op acks.
	Reason string `json:"reason,omitempty"`
}

// maxFinishedRemembered bounds the number of finished-job records retained
// purely for idempotent duplicate-cancel answers. Finished records beyond
// this bound are evicted oldest-first; memory therefore cannot grow without
// limit, even over very long process uptime.
const maxFinishedRemembered = 4096

// jobControl is the per-job cancellation handle held while a recipe cooks.
type jobControl struct {
	cancel func()
	// done flips to true when CookRecipeEnvelope returns, after which the
	// control moves to the finished map.
	done bool
	// cancelled records that the explicit cancel path was taken.
	cancelled bool
}

// JobRegistry tracks every in-flight recipe on this sprout plus a bounded
// history of recently finished ones, so that cancel requests are applied
// exactly once and duplicate requests converge to one idempotent answer.
type JobRegistry struct {
	mu       sync.Mutex
	active   map[string]*jobControl
	finished map[string]jobControl
	// finishOrder records finished JIDs in insertion order for FIFO eviction.
	finishOrder []string
}

// NewJobRegistry returns an empty job registry.
func NewJobRegistry() *JobRegistry {
	return &JobRegistry{
		active:   make(map[string]*jobControl),
		finished: make(map[string]jobControl),
	}
}

// defaultRegistry is the process-wide registry used by CookRecipeEnvelope
// and the sprout NATS cancel subscription.
var defaultRegistry = NewJobRegistry()

// DefaultJobRegistry returns the process-wide job registry.
func DefaultJobRegistry() *JobRegistry {
	return defaultRegistry
}

// Register creates an active control entry for jobID. It is called when a
// recipe starts cooking. A second registration for the same JID replaces the
// previous entry (JIDs are UUIDs, so this only happens in contrived tests).
func (r *JobRegistry) Register(jobID string) *jobControl {
	r.mu.Lock()
	defer r.mu.Unlock()
	// A new run supersedes any lingering finished record of the same JID.
	delete(r.finished, jobID)
	c := &jobControl{}
	r.active[jobID] = c
	return c
}

// BindCancel attaches the context cancel function to an active control entry.
// It must run under the registry lock so the cancel func is never read by
// RequestCancel while being written.
func (r *JobRegistry) BindCancel(jobID string, cancel func()) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if c, ok := r.active[jobID]; ok {
		c.cancel = cancel
	}
}

// markCancelled records that the explicit-cancel path was taken, at most once.
// Caller must hold r.mu.
func (c *jobControl) markCancelled() {
	c.cancelled = true
}

// finish moves an active control into the bounded finished history. It is
// called when CookRecipeEnvelope returns.
func (r *JobRegistry) finish(jobID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.active[jobID]
	if !ok {
		return
	}
	c.done = true
	delete(r.active, jobID)
	r.finished[jobID] = *c
	r.finishOrder = append(r.finishOrder, jobID)
	r.evictFinishedLocked()
}

// evictFinishedLocked drops the oldest finished records once the retained
// history exceeds maxFinishedRemembered. Caller must hold r.mu.
func (r *JobRegistry) evictFinishedLocked() {
	for len(r.finishOrder) > maxFinishedRemembered {
		oldest := r.finishOrder[0]
		r.finishOrder = r.finishOrder[1:]
		delete(r.finished, oldest)
	}
}

// RequestCancel applies a cancel request for jobID exactly once.
//
//   - For an active job the context cancel func is invoked once; the first
//     caller gets Cancelled=true, every subsequent duplicate gets a stable
//     idempotent ack (Cancelled=false, WasCancelled=true).
//   - For a finished job the request never reaches the job again; the ack
//     reports the terminal state.
//   - For an unknown JID ok is false and the caller should answer the NATS
//     request with a negative ack rather than retry blindly.
func (r *JobRegistry) RequestCancel(jobID string) (ack CancelAck, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	ack.JobID = jobID
	if c, active := r.active[jobID]; active {
		if c.cancelled {
			// Duplicate in-flight request: the one cancel already happened.
			ack.Acknowledged = true
			ack.WasCancelled = true
			ack.Reason = "duplicate cancel request; cancellation already in progress"
			return ack, true
		}
		c.markCancelled()
		if c.cancel != nil {
			c.cancel()
		}
		ack.Acknowledged = true
		ack.Cancelled = true
		return ack, true
	}

	if c, known := r.finished[jobID]; known {
		ack.Acknowledged = true
		ack.Terminal = true
		ack.WasCancelled = c.cancelled
		if c.cancelled {
			ack.Reason = "job was already cancelled"
		} else {
			ack.Reason = "job already reached a terminal state"
		}
		return ack, true
	}

	return CancelAck{Acknowledged: false, JobID: jobID, Reason: "unknown job id"}, false
}

// ActiveCount reports how many recipes are currently cooking. It is used by
// tests and diagnostics.
func (r *JobRegistry) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

// SetDefaultRegistry replaces the process-wide job registry and returns the
// previous one. It exists so integration harnesses can isolate state; normal
// operation uses the registry created at package initialization.
func SetDefaultRegistry(r *JobRegistry) *JobRegistry {
	prev := defaultRegistry
	defaultRegistry = r
	return prev
}

// RegisterActive creates an active control entry for jobID and binds the given
// cancel function. CookRecipeEnvelope performs the equivalent binding itself;
// this constructor lets external harnesses model an in-flight job.
func (r *JobRegistry) RegisterActive(jobID string, cancel func()) {
	r.Register(jobID)
	r.BindCancel(jobID, cancel)
}
