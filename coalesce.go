package subtitles

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// flight is one coalesced batch execution: either still running (done is
// open and out is nil) or finished and retained for the coalescing window.
type flight struct {
	done chan struct{}
	out  *BatchOutcome
	at   time.Time // completion time; zero while running
}

// Coalescer merges identical concurrent requests and replays a finished
// outcome for duplicates arriving inside the retention window.
//
// The map key is the canonical request key produced by coalesceKey. There is
// no background goroutine: expired entries are removed lazily on lookup and
// opportunistically during sweeps, so shutdown leaves no coalescer goroutines
// behind.
type Coalescer struct {
	mu      sync.Mutex
	window  time.Duration
	now     func() time.Time
	flights map[string]*flight
}

// NewCoalescer creates a Coalescer retaining finished flights for window.
// A non-positive window disables coalescing entirely.
func NewCoalescer(window time.Duration, now func() time.Time) *Coalescer {
	if now == nil {
		now = time.Now
	}
	return &Coalescer{window: window, now: now, flights: make(map[string]*flight)}
}

// Do runs run once for key. Callers that join an existing flight (in flight
// or a fresh completed replay) get joined=true and the shared outcome. The
// leader gets joined=false; run executes in its own goroutine and is tied
// to root (cancelled by Service.Shutdown).
func (c *Coalescer) Do(root context.Context, key string, run func(context.Context) *BatchOutcome) (out *BatchOutcome, joined bool) {
	if c.window <= 0 {
		return run(root), false
	}

	c.mu.Lock()
	if f, ok := c.flights[key]; ok {
		if f.at.IsZero() || c.now().Sub(f.at) < c.window {
			c.mu.Unlock()
			<-f.done
			return f.out, true
		}
		delete(c.flights, key)
	}
	c.sweepLocked()
	f := &flight{done: make(chan struct{})}
	c.flights[key] = f
	c.mu.Unlock()

	runCtx, cancel := context.WithCancel(root)
	go func() {
		// A panic inside one batch must fail that batch's waiters instead of
		// killing the whole process: the service isolates request failures.
		var res *BatchOutcome
		defer func() {
			if r := recover(); r != nil {
				res = &BatchOutcome{
					Status:  StatusFailed,
					Message: fmt.Sprintf("batch verification panicked: %v", r),
				}
			}
			cancel()
			c.mu.Lock()
			f.out = res
			f.at = c.now()
			c.mu.Unlock()
			close(f.done)
		}()
		res = run(runCtx)
	}()

	<-f.done
	return f.out, false
}

// sweepLocked drops completed flights whose retention window elapsed.
// Caller holds c.mu.
func (c *Coalescer) sweepLocked() {
	if len(c.flights) < 64 {
		return
	}
	now := c.now()
	for k, f := range c.flights {
		if !f.at.IsZero() && now.Sub(f.at) >= c.window {
			delete(c.flights, k)
		}
	}
}

// Len reports the number of tracked flights (tests/observability).
func (c *Coalescer) Len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.flights)
}
