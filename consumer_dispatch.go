package ginboot

import (
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"time"

	"github.com/klass-lk/ginboot/lifecycle"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

const (
	consumerTracer = "github.com/klass-lk/ginboot/consumer"
	// consumerSpanName is stable and shared by every consumer, with the
	// consumer's own name carried as an attribute — for the reason workerSpanName
	// gives: a span named after the consumer makes "show me every event handled"
	// impossible to express as one query.
	consumerSpanName = "ginboot.consumer.handle"
)

// DispatchResult is what came of handing a batch to a consumer.
type DispatchResult struct {
	// FailedIDs are the records that did not succeed, in the order they were
	// given. The caller reports these to the source so that only they are
	// redelivered.
	FailedIDs []string
	// Errors is one entry per failed record, keyed by id, for logging.
	Errors map[string]error
}

// Dispatch hands a batch of records to a consumer, one at a time.
//
// One record at a time, and one span each, because the unit that succeeds or
// fails is the record: a batch of ten where the fourth message is malformed must
// redeliver the fourth and none of the others. Handing the whole batch to the
// handler would make that distinction impossible to draw, and the usual result
// is the other nine being processed twice.
//
// A record that panics is a failed record, not a failed invocation. Letting the
// panic escape would fail the whole batch — including records already handled
// successfully, which would then be redelivered and handled again.
//
// The whole batch is admitted through the lifecycle coordinator as one unit.
// After shutdown begins, Dispatch does not start and every record is reported
// failed so the source redelivers the whole batch; during an admitted batch, a
// grace cancellation marks only the records not yet attempted. Per-record
// outcomes are durably stored when a pending store is attached, which is what
// lets a restart replay exactly what never succeeded.
func (r *ConsumerRegistry) Dispatch(ctx context.Context, c Consumer, events []Event) DispatchResult {
	result := DispatchResult{Errors: make(map[string]error)}

	r.mu.RLock()
	coord := r.coord
	store := r.store
	r.mu.RUnlock()

	// A zero-value registry (no constructor) still has to dispatch. Fall back
	// to a private coordinator rather than dereferencing nil; its gate simply
	// never closes in that configuration, which is the pre-lifecycle behavior.
	if coord == nil {
		r.mu.Lock()
		if r.coord == nil {
			r.coord = lifecycle.New()
		}
		coord = r.coord
		r.mu.Unlock()
	}

	id, runCtx, cancel, err := coord.Start(ctx, "batch", c.Name())
	if err != nil {
		// Gate closed. Nothing may be acknowledged: every record goes back to
		// the source for redelivery, and the refusal is counted by the
		// coordinator.
		for _, ev := range events {
			result.FailedIDs = append(result.FailedIDs, ev.ID)
			result.Errors[ev.ID] = err
		}
		r.persistBatch(c, events, result, lifecycle.OutcomeRejected)
		return result
	}
	defer cancel()

	for _, ev := range events {
		// A context that has been cancelled means the runtime is reclaiming this
		// invocation or the grace window ended. Everything not yet attempted is
		// left unacknowledged so the source redelivers it, rather than being
		// marked done by a handler that had no time to run.
		if ctxErr := runCtx.Err(); ctxErr != nil {
			result.FailedIDs = append(result.FailedIDs, ev.ID)
			result.Errors[ev.ID] = ctxErr
			continue
		}

		if handleErr := r.handleSafe(runCtx, c, ev); handleErr != nil {
			result.FailedIDs = append(result.FailedIDs, ev.ID)
			result.Errors[ev.ID] = handleErr
		}
	}

	// The unit's terminal outcome. A clean batch is success; anything else is
	// failure at unit level while the record-level results stay precise. When
	// the grace ended first, Complete hands back the incomplete outcome it
	// fixed, and this cannot overwrite it.
	unitErr := error(nil)
	if len(result.FailedIDs) > 0 {
		unitErr = fmt.Errorf("batch for consumer %q left %d record(s) unfinished",
			c.Name(), len(result.FailedIDs))
	}
	rec := coord.Complete(id, unitErr)
	r.persistBatch(c, events, result, rec.Outcome)

	return result
}

// persistBatch writes the per-record outcomes when durable storage is
// configured. Success records are written with their outcome so an operator
// can see the full picture, but only the redeliverable ones are replayed.
func (r *ConsumerRegistry) persistBatch(c Consumer, events []Event, result DispatchResult, unitOutcome lifecycle.Outcome) {
	r.mu.RLock()
	store := r.store
	r.mu.RUnlock()
	if store == nil {
		return
	}

	failed := make(map[string]bool, len(result.FailedIDs))
	for _, id := range result.FailedIDs {
		failed[id] = true
	}

	pending := make([]lifecycle.PendingEvent, 0, len(events))
	for _, ev := range events {
		out := lifecycle.OutcomeSuccess
		if failed[ev.ID] {
			// Refused and grace-cancelled records keep their precise state so
			// replay statistics can distinguish them from ordinary failures.
			switch {
			case unitOutcome == lifecycle.OutcomeRejected:
				out = lifecycle.OutcomeRejected
			case result.Errors[ev.ID] != nil &&
				(isContextError(result.Errors[ev.ID])):
				out = lifecycle.OutcomeCancelled
			default:
				out = lifecycle.OutcomeFailed
			}
		}
		pending = append(pending, lifecycle.PendingEvent{
			ID:         ev.ID,
			Outcome:    out,
			Body:       ev.Body,
			Attributes: ev.Attributes,
		})
	}

	rec := lifecycle.BatchRecord{
		UnitRecord: lifecycle.UnitRecord{
			Kind:    "batch",
			Name:    c.Name(),
			Outcome: unitOutcome,
		},
		Consumer: c.Name(),
		Events:   pending,
	}
	_ = store.SaveBatch(rec)
}

func isContextError(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

// handleSafe runs one record, converting a panic into an error and recording a
// span either way.
func (r *ConsumerRegistry) handleSafe(ctx context.Context, c Consumer, ev Event) (err error) {
	source := c.Source()

	// Registered before the recovery below so that it closes after it — defers
	// run last-registered-first — and therefore observes the error a panic
	// produced rather than reporting the record as handled.
	//
	// otel.Tracer resolves to a no-op unless an application imported
	// instrumentation, so this costs an interface call in the applications that
	// did not.
	ctx, span := otel.Tracer(consumerTracer).Start(ctx, consumerSpanName,
		trace.WithSpanKind(trace.SpanKindConsumer),
		trace.WithAttributes(
			attribute.String("ginboot.consumer", c.Name()),
			attribute.String("ginboot.consumer.kind", string(source.Kind)),
			attribute.String("ginboot.consumer.source", source.Ref),
			attribute.String("ginboot.consumer.record_id", ev.ID),
		))
	start := time.Now()
	defer func() {
		span.SetAttributes(
			attribute.String("ginboot.consumer.outcome", outcomeOf(err)),
			attribute.Int64("ginboot.consumer.duration_ms", time.Since(start).Milliseconds()),
		)
		if err != nil {
			span.RecordError(err)
			span.SetStatus(codes.Error, err.Error())
		} else {
			span.SetStatus(codes.Ok, "")
		}
		span.End()
	}()

	defer func() {
		if rec := recover(); rec != nil {
			stack := string(debug.Stack())
			err = fmt.Errorf("consumer %q panicked handling %s: %v", c.Name(), ev.ID, rec)
			r.logger.Error(fmt.Sprintf("[Consumers] %v\n%s", err, stack))
		}
	}()

	err = c.Handle(ctx, ev)
	if err != nil {
		r.logger.Error(fmt.Sprintf("[Consumers] consumer %q failed on %s after %v: %v",
			c.Name(), ev.ID, time.Since(start), err))
	}
	return err
}
