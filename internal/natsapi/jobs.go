package natsapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	intauth "github.com/gogrlx/grlx/v2/internal/auth"
	"github.com/gogrlx/grlx/v2/internal/cook"
	"github.com/gogrlx/grlx/v2/internal/jobs"
	"github.com/gogrlx/grlx/v2/internal/rbac"
	nats "github.com/nats-io/nats.go"
)

var jobStore *jobs.Store

// sproutCancelTimeout bounds how long the farmer waits for a sprout to accept
// a cancel request. A timeout is a definite failure the caller can retry; it
// never silently reports success.
const sproutCancelTimeout = 5 * time.Second

var (
	// ErrCancelBusUnavailable is returned when the message bus connection is
	// down, so the caller gets an explicit failure instead of a false success.
	ErrCancelBusUnavailable = errors.New("message bus unavailable; cancel not delivered")
	// ErrSproutUnreachable is returned when a sprout does not answer a cancel
	// request within the timeout.
	ErrSproutUnreachable = errors.New("sprout did not acknowledge cancel; job may still be running")
	// ErrJobNotCancellable is returned when the job has already reached a
	// terminal state that is not cancellation.
	ErrJobNotCancellable = errors.New("job cannot be cancelled")
)

// inflightCancels deduplicates concurrent cancel requests for the same JID so
// that at most one cancel message is ever sent to a sprout. Waiters block on
// the per-JID channel and converge on the single result.
type inflightCancels struct {
	mu     sync.Mutex
	active map[string]chan cancelOutcome
}

type cancelOutcome struct {
	resp JobsCancelResponse
	err  error
}

var cancelsInFlight = &inflightCancels{active: make(map[string]chan cancelOutcome)}

func init() {
	jobStore = jobs.NewStore()
}

// SetJobStore wires the API handlers to a specific indexed store. The farmer
// process calls this so the API-facing handlers and the NATS job-event
// subscriptions share one Store (and therefore one in-memory index) over the
// same directory, instead of maintaining two independent indexes. Tests use
// setupJobStore to substitute a temporary-directory store.
func SetJobStore(s *jobs.Store) {
	if s != nil {
		jobStore = s
	}
}

// JobsListParams holds optional parameters for listing jobs.
type JobsListParams struct {
	Limit int    `json:"limit,omitempty"`
	User  string `json:"user,omitempty"` // filter by invoking user pubkey
}

// JobsGetParams identifies a job by JID.
type JobsGetParams struct {
	JID string `json:"jid"`
}

// JobsForSproutParams identifies a sprout for job listing.
type JobsForSproutParams struct {
	SproutID string `json:"sprout_id"`
}

func handleJobsList(params json.RawMessage) (any, error) {
	var p JobsListParams
	if len(params) > 0 {
		json.Unmarshal(params, &p)
	}
	limit := p.Limit
	if limit <= 0 {
		limit = 50
	}
	summaries, err := jobStore.ListAllJobs(limit)
	if err != nil {
		return nil, err
	}
	if summaries == nil {
		summaries = []jobs.JobSummary{}
	}

	// Scope filtering: if the user has scoped view access, filter the
	// job list to only include jobs for sprouts they can view.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(params) > 0 {
			json.Unmarshal(params, &tp)
		}
		if tp.Token != "" {
			sproutIDs := make([]string, 0, len(summaries))
			seen := make(map[string]bool)
			for _, s := range summaries {
				if s.SproutID != "" && !seen[s.SproutID] {
					sproutIDs = append(sproutIDs, s.SproutID)
					seen[s.SproutID] = true
				}
			}
			allowed := filterSproutsByScope(tp.Token, rbac.ActionView, sproutIDs)
			if allowed != nil {
				allowedSet := make(map[string]bool, len(allowed))
				for _, id := range allowed {
					allowedSet[id] = true
				}
				filtered := make([]jobs.JobSummary, 0, len(summaries))
				for _, s := range summaries {
					if s.SproutID == "" || allowedSet[s.SproutID] {
						filtered = append(filtered, s)
					}
				}
				summaries = filtered
			}
		}
	}

	// Filter by invoking user if requested.
	if p.User != "" {
		filtered := make([]jobs.JobSummary, 0, len(summaries))
		for _, s := range summaries {
			if s.InvokedBy == p.User {
				filtered = append(filtered, s)
			}
		}
		summaries = filtered
	}

	return summaries, nil
}

func handleJobsGet(params json.RawMessage) (any, error) {
	var p JobsGetParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}
	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		return nil, err
	}
	return summary, nil
}

// JobsDeleteParams identifies a job to delete by JID.
type JobsDeleteParams struct {
	JID string `json:"jid"`
}

func handleJobsDelete(params json.RawMessage) (any, error) {
	var p JobsDeleteParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}

	// Look up the job first to check scope access and terminal state.
	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		if errors.Is(err, jobs.ErrJobNotFound) {
			// Idempotent: a concurrent delete already removed it, so the
			// caller's intent ("this job must be gone") is satisfied with no
			// additional side effects.
			return JobsDeleteResponse{
				JID:     p.JID,
				Message: "job already deleted",
			}, nil
		}
		return nil, err
	}

	// Scope check: verify the user can delete jobs on this sprout.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(params) > 0 {
			json.Unmarshal(params, &tp)
		}
		if tp.Token != "" && summary.SproutID != "" {
			if err := checkScopedAccess(tp.Token, rbac.ActionJobAdmin, []string{summary.SproutID}); err != nil {
				return nil, rbac.ErrAccessDenied
			}
		}
	}

	// Only terminated jobs may be deleted. A running/pending job must be
	// cancelled (and reach a terminal state) before it can be removed.
	if !summary.Status.IsTerminal() {
		return nil, fmt.Errorf("%w: status is %s", jobs.ErrJobNotTerminal, summary.Status)
	}

	if err := jobStore.DeleteJob(p.JID); err != nil {
		if errors.Is(err, jobs.ErrJobNotFound) {
			// Idempotent: a concurrent delete already removed it, so the
			// caller's intent ("this job must be gone") is satisfied with no
			// additional side effects.
			return JobsDeleteResponse{
				JID:     p.JID,
				Message: "job already deleted",
			}, nil
		}
		return nil, err
	}

	return JobsDeleteResponse{
		JID:     p.JID,
		Message: "job deleted",
	}, nil
}

func handleJobsCancel(params json.RawMessage) (any, error) {
	var p JobsGetParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.JID == "" {
		return nil, fmt.Errorf("jid is required")
	}

	// Coalesce concurrent cancels for the same JID onto one in-flight request
	// so the sprout receives the cancel message at most once.
	if ch, waited := cancelsInFlight.joinOrStart(p.JID); waited {
		outcome := <-ch
		if outcome.err != nil {
			return nil, outcome.err
		}
		return outcome.resp, nil
	}

	// This caller is the leader: run exactly one authoritative attempt, then
	// broadcast the result to any waiters and clear the in-flight slot.
	outcome := runCancel(p, params)
	cancelsInFlight.complete(p.JID, outcome)
	if outcome.err != nil {
		return nil, outcome.err
	}
	return outcome.resp, nil
}

// runCancel performs the single authoritative cancel attempt for a JID.
func runCancel(p JobsGetParams, rawParams json.RawMessage) cancelOutcome {
	summary, err := jobStore.FindJob(p.JID)
	if err != nil {
		return cancelOutcome{err: err}
	}

	// Scope check against the job's sprout_id, which is only known after lookup.
	if !intauth.DangerouslyAllowRoot() {
		var tp tokenParams
		if len(rawParams) > 0 {
			json.Unmarshal(rawParams, &tp)
		}
		if tp.Token != "" && summary.SproutID != "" {
			if err := checkScopedAccess(tp.Token, rbac.ActionJobAdmin, []string{summary.SproutID}); err != nil {
				return cancelOutcome{err: rbac.ErrAccessDenied}
			}
		}
	}

	// Idempotency on terminal states: an already-cancelled job converges to a
	// success no-op without sending another message. Other terminal states
	// (succeeded/failed/partial) cannot be cancelled.
	switch summary.Status {
	case jobs.JobCancelled:
		return cancelOutcome{resp: JobsCancelResponse{
			JID:     p.JID,
			Sprout:  summary.SproutID,
			Message: "job already cancelled",
		}}
	case jobs.JobSucceeded, jobs.JobFailed, jobs.JobPartial:
		return cancelOutcome{err: fmt.Errorf("%w: status is %s", ErrJobNotCancellable, summary.Status)}
	}

	if natsConn == nil || !natsConn.IsConnected() {
		// Explicit failure: nothing was sent, so a later retry is safe and
		// cannot double-deliver.
		return cancelOutcome{err: ErrCancelBusUnavailable}
	}

	subject := SproutSubject(summary.SproutID, SproutCancel)
	cancelMsg, _ := json.Marshal(cook.CancelRequest{JID: p.JID})

	// Request/reply (not fire-and-forget): the sprout's ack proves delivery and
	// lets the farmer distinguish "cancelled", "duplicate", and "unknown job".
	msg, err := natsConn.Request(subject, cancelMsg, sproutCancelTimeout)
	if err != nil {
		// ErrTimeout: the sprout is connected but not answering. ErrNoResponders:
		// no sprout is subscribed on the subject at all (offline / never joined).
		// Both mean the cancel did not reach a live sprout.
		if errors.Is(err, nats.ErrTimeout) || errors.Is(err, nats.ErrNoResponders) {
			return cancelOutcome{err: fmt.Errorf("%w (jid=%s, sprout=%s)", ErrSproutUnreachable, p.JID, summary.SproutID)}
		}
		// Connection blip: report failure explicitly; the message was not
		// acknowledged so a retry cannot double-process on the sprout because
		// its registry dedupes by JID regardless.
		return cancelOutcome{err: fmt.Errorf("%w: %v", ErrCancelBusUnavailable, err)}
	}

	var ack cook.CancelAck
	if err := json.Unmarshal(msg.Data, &ack); err != nil {
		return cancelOutcome{err: fmt.Errorf("invalid cancel ack from sprout: %w", err)}
	}
	if !ack.Acknowledged {
		return cancelOutcome{err: fmt.Errorf("%w: sprout rejected cancel: %s", ErrSproutUnreachable, ack.Reason)}
	}

	// Record the durable cancel terminal state now that delivery is confirmed.
	// MarkCancelled is idempotent and refuses to regress any other terminal
	// state, so a job that finished during the in-flight request keeps its
	// real outcome.
	status, applied, markErr := jobStore.MarkCancelled(p.JID)
	if markErr != nil {
		// The sprout already stopped the job; surface the persistence failure
		// rather than claiming full success, but the cancel did reach the node.
		return cancelOutcome{err: fmt.Errorf("cancel delivered but failed to record state: %w", markErr)}
	}

	message := "cancel request acknowledged by sprout"
	if !applied && status == jobs.JobCancelled {
		message = "job already cancelled"
	} else if !applied {
		// The job reached another terminal state concurrently; reflect truth.
		return cancelOutcome{resp: JobsCancelResponse{
			JID:     p.JID,
			Sprout:  summary.SproutID,
			Message: fmt.Sprintf("job reached terminal state %s before cancel was recorded", status),
		}}
	}

	return cancelOutcome{resp: JobsCancelResponse{
		JID:     p.JID,
		Sprout:  summary.SproutID,
		Message: message,
	}}
}

// joinOrStart either attaches the caller to an existing in-flight cancel for
// jid (waited=true) or registers a new one (waited=false). The returned
// channel is buffered so the single producer never blocks on waiters that
// give up.
func (c *inflightCancels) joinOrStart(jid string) (ch chan cancelOutcome, waited bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if existing, ok := c.active[jid]; ok {
		return existing, true
	}
	ch = make(chan cancelOutcome, 1)
	c.active[jid] = ch
	return ch, false
}

// complete publishes the leader's outcome to all waiters and frees the slot
// so a later retry runs a fresh attempt. The channel is buffered, so the send
// cannot block; close is used as a broadcast in case additional waiters join
// in the tiny window before the slot is removed.
func (c *inflightCancels) complete(jid string, outcome cancelOutcome) {
	c.mu.Lock()
	ch, ok := c.active[jid]
	if ok {
		delete(c.active, jid)
	}
	c.mu.Unlock()
	if !ok {
		return
	}
	ch <- outcome
	close(ch)
}

func handleJobsListForSprout(params json.RawMessage) (any, error) {
	var p JobsForSproutParams
	if err := json.Unmarshal(params, &p); err != nil {
		return nil, err
	}
	if p.SproutID == "" {
		return nil, fmt.Errorf("sprout_id is required")
	}

	summaries, err := jobStore.ListJobsForSprout(p.SproutID)
	if err != nil {
		return nil, err
	}
	if summaries == nil {
		summaries = []jobs.JobSummary{}
	}
	return summaries, nil
}
