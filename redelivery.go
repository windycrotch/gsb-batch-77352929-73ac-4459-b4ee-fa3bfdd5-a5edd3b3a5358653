package ginboot

import (
	"context"
	"fmt"
	"time"

	"github.com/klass-lk/ginboot/lifecycle"
)

// ReplayPendingBatches re-offers every batch the pending store holds that never
// reached success, before the process starts accepting new traffic.
//
// This is the restart half of the redelivery contract. A batch marked failed,
// cancelled, incomplete or rejected during the previous life is read back and
// run through the same Dispatch path a live delivery uses, so the rules cannot
// diverge: records that already succeeded are not replayed, and an event id is
// never considered finished until its handler returns success.
//
// The call is best effort and bounded: a replay that itself fails leaves the
// stored record in place for the next restart rather than blocking startup
// indefinitely. It runs before the coordinator gate can close.
func (r *ConsumerRegistry) ReplayPendingBatches(ctx context.Context) ReplayReport {
	report := ReplayReport{ByConsumer: map[string]ReplayConsumerReport{}}

	// Snapshot under the lock and release it before doing any work: All() takes
	// the same lock itself, so calling it while holding it would be a
	// self-deadlock the moment a writer waits.
	r.mu.RLock()
	store := r.store
	coord := r.coord
	r.mu.RUnlock()
	consumers := r.All()

	if store == nil {
		return report
	}

	// Redelivery happens while the gate is still open. Guard anyway: a replay
	// invoked from a test after shutdown must be refused cleanly rather than
	// start work under a closed gate.
	if coord != nil && coord.ShuttingDown() {
		return report
	}

	for _, c := range consumers {
		batches, err := store.LoadBatches(c.Name())
		if err != nil {
			r.logger.Error(fmt.Sprintf("[Consumers] pending batches for %q could not be read: %v", c.Name(), err))
			report.Errors++
			continue
		}
		cr := ReplayConsumerReport{AttemptedBatches: len(batches)}

		for _, stored := range batches {
			var replay []Event
			for _, ev := range stored.Events {
				if ev.Outcome.Redeliverable() {
					replay = append(replay, Event{
						ID:         ev.ID,
						Body:       ev.Body,
						Attributes: ev.Attributes,
						Source:     c.Source(),
					})
				}
			}
			if len(replay) == 0 {
				// Every record succeeded but no tombstone was written — resolve
				// it so it does not resurface.
				_ = store.ResolveBatch(c.Name(), stored.Attempt)
				cr.ResolvedBatches++
				continue
			}

			result := r.Dispatch(ctx, c, replay)
			if len(result.FailedIDs) == 0 {
				if err := store.ResolveBatch(c.Name(), stored.Attempt); err != nil {
					r.logger.Error(fmt.Sprintf("[Consumers] resolving redelivered batch %d for %q: %v",
						stored.Attempt, c.Name(), err))
					report.Errors++
				} else {
					cr.ResolvedBatches++
				}
			} else {
				cr.UnresolvedRecords += len(result.FailedIDs)
			}
		}

		report.ByConsumer[c.Name()] = cr
	}
	return report
}

// ReplayConsumerReport is the replay outcome for one consumer.
type ReplayConsumerReport struct {
	AttemptedBatches  int
	ResolvedBatches   int
	UnresolvedRecords int
}

// ReplayReport aggregates replay outcomes across consumers.
type ReplayReport struct {
	ByConsumer map[string]ReplayConsumerReport
	Errors     int
}

// lifecycleSnapshot is the JSON shape of the observability endpoint. It keeps
// the lifecycle package's own types out of the wire contract directly, so a
// change there cannot silently change what operators scrape.
type lifecycleSnapshot struct {
	ShuttingDown    bool             `json:"shuttingDown"`
	SignalAt        time.Time        `json:"signalAt,omitempty"`
	Grace           string           `json:"grace"`
	Active          int              `json:"active"`
	Accepted        int64            `json:"accepted"`
	Rejected        int64            `json:"rejected"`
	Completed       int64            `json:"completed"`
	ByOutcome       map[string]int64 `json:"byOutcome"`
	SkippedOverlaps int64            `json:"skippedOverlaps"`
}

// snapshot renders the combined scheduler/consumer view for the endpoint.
func (s *Server) lifecycleSnapshot() lifecycleSnapshot {
	coord := s.sharedCoordinator()
	snap := coord.Snapshot()
	by := make(map[string]int64, len(snap.ByOutcome))
	for k, v := range snap.ByOutcome {
		by[string(k)] = v
	}
	out := lifecycleSnapshot{
		ShuttingDown: snap.ShuttingDown,
		SignalAt:     snap.SignalAt,
		Grace:        snap.Grace.String(),
		Active:       snap.Active,
		Accepted:     snap.Accepted,
		Rejected:     snap.Rejected,
		Completed:    snap.Completed,
		ByOutcome:    by,
	}
	if s.scheduler != nil {
		out.SkippedOverlaps = s.scheduler.SkippedOverlaps()
	}
	return out
}
