package lifecycle

import (
	"context"
)

// Supervise admits one unit through the coordinator, runs fn under its grace
// context, and records the terminal outcome whatever fn does — including
// panicking. It is the single entry point both the scheduled-task runner and
// the batch processor use, so the shutdown rules cannot be implemented two
// different ways.
//
// The returned record is always terminal: when the gate was closed the record
// is OutcomeRejected and fn is not invoked; when the grace ended mid-run the
// coordinator has already fixed the outcome as incomplete and the result
// reflects that, regardless of what fn eventually returns.
func Supervise(ctx context.Context, c *Coordinator, kind, name string, fn func(ctx context.Context) error) UnitRecord {
	id, runCtx, cancel, err := c.Start(ctx, kind, name)
	if err != nil {
		return UnitRecord{
			Kind:    kind,
			Name:    name,
			Outcome: OutcomeRejected,
			Detail:  err.Error(),
		}
	}
	defer cancel()

	runErr := runSafely(runCtx, fn)
	return c.Complete(id, runErr)
}

// runSafely converts a panic in supervised work into an ordinary error so the
// unit reaches Failed rather than tearing the process down. The distinction
// matters most during shutdown: a panic must not bypass Complete and leave the
// unit looking active past the grace deadline.
func runSafely(ctx context.Context, fn func(ctx context.Context) error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = &PanicError{Recovered: r}
		}
	}()
	return fn(ctx)
}

// PanicError wraps a value recovered from a panicking unit.
type PanicError struct {
	Recovered any
}

func (e *PanicError) Error() string {
	return "lifecycle: supervised unit panicked: " + stringify(e.Recovered)
}

func stringify(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case error:
		return t.Error()
	default:
		return "panic"
	}
}
