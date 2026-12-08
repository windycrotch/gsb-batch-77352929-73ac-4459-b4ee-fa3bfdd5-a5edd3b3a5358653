package lifecycle

import (
	"context"
	"fmt"
)

// Event is one record handed to a batch handler. It mirrors the framework's
// own consumer Event without importing it, so the lifecycle module has no
// dependencies and the two can stay in separate modules.
type Event struct {
	ID         string
	Body       []byte
	Attributes map[string]string
}

// EventHandler processes a single event. The unit of success or failure is the
// record, never the batch: one bad record must fail that record and leave the
// rest distinguishable.
type EventHandler func(ctx context.Context, ev Event) error

// BatchResult is the per-record outcome of one dispatch.
type BatchResult struct {
	// Outcomes is indexed identically to the input batch. Every entry is
	// terminal once DispatchBatch returns — including records never attempted
	// under a cancelled context, which are marked cancelled rather than left
	// blank.
	Outcomes []RecordOutcome
	// Unit is the batch-level record the coordinator wrote.
	Unit UnitRecord
}

// RecordOutcome pairs an event id with what happened to it.
type RecordOutcome struct {
	ID      string
	Outcome Outcome
	Detail  string
}

// Succeeded reports whether every record in the result reached success. A
// batch with one failed, cancelled or incomplete record is not all-success.
func (r BatchResult) Succeeded() bool {
	for _, o := range r.Outcomes {
		if o.Outcome != OutcomeSuccess {
			return false
		}
	}
	return true
}

// FailedIDs lists every record that must be redelivered. Anything that did not
// succeed is included, so an event id can never be discarded before success.
func (r BatchResult) FailedIDs() []string {
	var ids []string
	for _, o := range r.Outcomes {
		if o.Outcome.Redeliverable() {
			ids = append(ids, o.ID)
		}
	}
	return ids
}

// BatchProcessor dispatches batches under a coordinator and records per-record
// outcomes in a BatchStore.
type BatchProcessor struct {
	coord   *Coordinator
	store   BatchStore
	handler EventHandler
}

// NewBatchProcessor binds a coordinator, a durable store and the handler that
// actually processes records. A nil store is tolerated: the processor then
// tracks outcomes in memory only, which is useful in tests and on runtimes
// that persist elsewhere.
func NewBatchProcessor(coord *Coordinator, store BatchStore, handler EventHandler) *BatchProcessor {
	return &BatchProcessor{coord: coord, store: store, handler: handler}
}

// DispatchBatch runs one batch as a single supervised unit while preserving
// each record's individual result.
//
// The batch is admitted or rejected as a unit — once shutdown begins no new
// batch starts and the refusal is counted — but inside an admitted batch every
// record is handled on its own merits. A record failure marks only that
// record; the batch as a whole is never reported all-success. When the grace
// context ends, every record not yet attempted is marked cancelled and the
// batch-level unit is recorded incomplete, so the restart's redelivery set
// contains precisely the records that did not succeed.
func (p *BatchProcessor) DispatchBatch(parent context.Context, consumer string, events []Event) BatchResult {
	result := BatchResult{Outcomes: make([]RecordOutcome, 0, len(events))}

	id, ctx, cancel, err := p.coord.Start(parent, "batch", consumer)
	if err != nil {
		// Gate closed. Every record is redeliverable; record the refusal once at
		// batch level and per record so the caller can report the full set.
		for _, ev := range events {
			result.Outcomes = append(result.Outcomes, RecordOutcome{
				ID:      ev.ID,
				Outcome: OutcomeRejected,
				Detail:  err.Error(),
			})
		}
		result.Unit = UnitRecord{
			Kind:    "batch",
			Name:    consumer,
			Outcome: OutcomeRejected,
			Detail:  err.Error(),
		}
		p.saveBatch(result.Unit, consumer, events, result.Outcomes)
		return result
	}
	defer cancel()

	unitErr := p.runRecords(ctx, id, consumer, events, &result)
	result.Unit = p.coord.Complete(id, unitErr)

	// The coordinator may have fixed the unit as incomplete at the grace
	// deadline. In that case any record we never reached has already been
	// marked cancelled inside runRecords; persist the final per-record picture
	// alongside the fixed unit outcome.
	p.saveBatch(result.Unit, consumer, events, result.Outcomes)
	return result
}

// runRecords handles records one at a time until the batch is done or the
// grace context is cancelled. It returns an error describing the batch-level
// outcome, which Complete maps while endGrace may still override it.
func (p *BatchProcessor) runRecords(ctx context.Context, id int64, consumer string, events []Event, result *BatchResult) error {
	var firstErr error
	attempted := 0

	for _, ev := range events {
		if ctxErr := ctx.Err(); ctxErr != nil {
			// The grace window ended. Records not yet attempted are cancelled,
			// not failed and certainly not succeeded: they go back for
			// redelivery. Marking them here rather than after the loop keeps the
			// per-record list aligned with the input order.
			for _, remaining := range events[attempted:] {
				result.Outcomes = append(result.Outcomes, RecordOutcome{
					ID:      remaining.ID,
					Outcome: OutcomeCancelled,
					Detail:  ctxErr.Error(),
				})
			}
			if firstErr == nil {
				firstErr = ctxErr
			}
			return firstErr
		}

		outcome, recErr := p.handleOne(ctx, ev)
		if recErr != nil && firstErr == nil {
			firstErr = recErr
		}
		result.Outcomes = append(result.Outcomes, outcome)
		attempted++
	}
	return firstErr
}

// handleOne runs a single record with panic containment.
func (p *BatchProcessor) handleOne(ctx context.Context, ev Event) (RecordOutcome, error) {
	var recErr error
	func() {
		defer func() {
			if r := recover(); r != nil {
				recErr = &PanicError{Recovered: r}
			}
		}()
		recErr = p.handler(ctx, ev)
	}()

	out := RecordOutcome{ID: ev.ID}
	switch {
	case recErr != nil:
		out.Outcome = OutcomeFailed
		out.Detail = recErr.Error()
	default:
		out.Outcome = OutcomeSuccess
	}
	return out, recErr
}

// saveBatch writes the durable per-record picture when a store is attached.
func (p *BatchProcessor) saveBatch(unit UnitRecord, consumer string, events []Event, outcomes []RecordOutcome) {
	if p.store == nil {
		return
	}
	pending := make([]PendingEvent, 0, len(events))
	byID := make(map[string]RecordOutcome, len(outcomes))
	for _, o := range outcomes {
		byID[o.ID] = o
	}
	for _, ev := range events {
		o := byID[ev.ID]
		// Only non-successful records are carried for replay, but the full
		// outcome set is kept so an operator reading the file can still see what
		// succeeded.
		pending = append(pending, PendingEvent{
			ID:         ev.ID,
			Outcome:    o.Outcome,
			Body:       ev.Body,
			Attributes: ev.Attributes,
		})
	}
	rec := BatchRecord{
		UnitRecord: unit,
		Consumer:   consumer,
		Events:     pending,
	}
	_ = p.store.SaveBatch(rec)
}

// Redeliver replays one stored batch through the handler, passing only records
// that never reached success. When every remaining record succeeds the stored
// attempt is resolved; otherwise its updated record is written again and the
// unresolved ids are returned.
//
// The replay is itself supervised: a restart that is itself stopped mid-replay
// leaves the same durable record behind rather than a half-acknowledged one.
func (p *BatchProcessor) Redeliver(parent context.Context, stored BatchRecord) ([]string, error) {
	var toRetry []Event
	for _, ev := range stored.Events {
		if ev.Outcome.Redeliverable() {
			toRetry = append(toRetry, Event{
				ID:         ev.ID,
				Body:       ev.Body,
				Attributes: ev.Attributes,
			})
		}
	}
	if len(toRetry) == 0 {
		return nil, p.resolve(stored)
	}

	result := p.DispatchBatch(parent, stored.Consumer, toRetry)
	if result.Succeeded() {
		return nil, p.resolve(stored)
	}
	return result.FailedIDs(), fmt.Errorf("lifecycle: redelivery of attempt %d left %d records unfinished",
		stored.Attempt, len(result.FailedIDs()))
}

func (p *BatchProcessor) resolve(stored BatchRecord) error {
	if p.store == nil {
		return nil
	}
	return p.store.ResolveBatch(stored.Consumer, stored.Attempt)
}

// RedeliverAll replays every unresolved batch for a consumer in arrival order.
// It returns the ids still unresolved after the pass.
func (p *BatchProcessor) RedeliverAll(ctx context.Context, consumer string) ([]string, error) {
	if p.store == nil {
		return nil, nil
	}
	batches, err := p.store.LoadBatches(consumer)
	if err != nil {
		return nil, err
	}
	var unresolved []string
	for _, b := range batches {
		ids, err := p.Redeliver(ctx, b)
		unresolved = append(unresolved, ids...)
		if err != nil && len(ids) == 0 {
			return unresolved, err
		}
	}
	return unresolved, nil
}
