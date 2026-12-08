package worker

import (
	"context"
	"testing"
	"time"
)

func TestDetachedContextSurvivesCancellation(t *testing.T) {
	parent, cancel := context.WithCancel(context.Background())
	type ctxKey string
	parent = context.WithValue(parent, ctxKey("trace"), "t-123")

	detached, dCancel := detachedContext(parent)
	defer dCancel()

	cancel() // parent is canceled; the detached context must not be.

	if err := detached.Err(); err != nil {
		t.Fatalf("detached context should not inherit parent cancellation, got %v", err)
	}
	if got := detached.Value(ctxKey("trace")); got != "t-123" {
		t.Fatalf("detached context value = %v, want t-123", got)
	}
}

func TestDetachedContextHasBoundedDeadline(t *testing.T) {
	detached, cancel := detachedContext(context.Background())
	defer cancel()

	deadline, ok := detached.Deadline()
	if !ok {
		t.Fatal("detached context should carry a bounded timeout deadline")
	}
	remaining := time.Until(deadline)
	if remaining <= 0 || remaining > dbWriteTimeout {
		t.Fatalf("remaining deadline = %v, want within %v", remaining, dbWriteTimeout)
	}
}

func TestDetachedContextNilSafe(t *testing.T) {
	detached, cancel := detachedContext(nil)
	defer cancel()
	if err := detached.Err(); err != nil {
		t.Fatalf("nil-parent detached context should start open, got %v", err)
	}
}
