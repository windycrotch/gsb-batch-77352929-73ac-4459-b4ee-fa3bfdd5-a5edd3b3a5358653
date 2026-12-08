package worker

import (
	"context"
	"time"
)

// dbWriteTimeout bounds state-transition writes performed after the asynq
// handler context has been canceled during graceful shutdown.
const dbWriteTimeout = 5 * time.Second

// detachedContext returns a context that preserves the values (logger, trace
// id, etc.) of ctx but is not canceled when ctx is. State transitions must be
// durably written even when asynq cancels the handler context on shutdown,
// otherwise a task could finish without its terminal state being recorded. A
// bounded timeout keeps a stalled database from blocking process exit forever.
// Callers must invoke the returned cancel function when the writes are done.
func detachedContext(ctx context.Context) (context.Context, context.CancelFunc) {
	base := context.Background()
	if ctx != nil {
		base = context.WithoutCancel(ctx)
	}
	return context.WithTimeout(base, dbWriteTimeout)
}
