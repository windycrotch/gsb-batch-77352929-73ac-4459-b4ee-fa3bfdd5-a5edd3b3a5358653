package responder

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
)

// executor runs hook handlers for accepted deliveries and supports graceful
// shutdown: it stops accepting new work, waits up to a grace period for
// in-flight handlers to finish, then cancels their context so commands that
// exceed the grace period are terminated.
type executor struct {
	ctx    context.Context
	cancel context.CancelFunc

	mu          sync.Mutex
	accepting   bool
	wg          sync.WaitGroup
	gracePeriod time.Duration
	inflight    atomic.Int64
}

func newExecutor(gracePeriod time.Duration) *executor {
	if gracePeriod <= 0 {
		gracePeriod = defaultShutdownGracePeriod
	}

	ctx, cancel := context.WithCancel(context.Background())

	return &executor{
		ctx:         ctx,
		cancel:      cancel,
		accepting:   true,
		gracePeriod: gracePeriod,
	}
}

// isAccepting reports whether new deliveries are still being accepted. When
// false, callers should reject new callbacks (and must not consume dedup
// records) so GitHub will redeliver to a healthy instance.
func (e *executor) isAccepting() bool {
	e.mu.Lock()
	defer e.mu.Unlock()

	return e.accepting
}

// dispatch runs h in a tracked goroutine. It returns false without running h
// if the executor is shutting down.
func (e *executor) dispatch(h HookHandler, eventType, deliveryID string, payload []byte) bool {
	e.mu.Lock()

	if !e.accepting {
		e.mu.Unlock()

		return false
	}

	e.wg.Add(1)
	e.mu.Unlock()

	inflight := e.inflight.Add(1)
	actionsInflight.Set(float64(inflight))

	go func() {
		defer e.wg.Done()
		defer func() {
			actionsInflight.Set(float64(e.inflight.Add(-1)))
		}()

		h(e.ctx, eventType, deliveryID, payload)
	}()

	return true
}

// shutdown stops accepting new work, then waits up to the grace period for
// in-flight handlers. Handlers still running after the grace period have
// their context cancelled (which kills any commands started with
// exec.CommandContext) and are waited on until they actually exit, so no
// goroutine or child process is leaked. It reports whether all handlers
// completed within the grace period.
func (e *executor) shutdown() bool {
	e.mu.Lock()
	e.accepting = false
	e.mu.Unlock()

	done := make(chan struct{})

	go func() {
		e.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-time.After(e.gracePeriod):
	}

	inflight := e.inflight.Load()
	slog.Warn("grace period exceeded, terminating in-flight commands",
		"gracePeriod", e.gracePeriod,
		"inflight", inflight)

	// cancel the handler context - exec.CommandContext kills the process -
	// then wait for the handlers to unwind so nothing outlives the process
	e.cancel()
	<-done

	slog.Info("in-flight commands terminated", "count", inflight)
	actionsKilledTotal.Add(float64(inflight))

	return false
}
