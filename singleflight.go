package axios4go

import "sync"

// flightGroup coalesces concurrent executions that share a key. The first
// caller for a key becomes the leader and runs the supplied function exactly
// once; every other caller blocks until the leader finishes and then receives
// the leader's outcome. Entries are removed as soon as the flight settles, so
// a later request for the same key starts a fresh flight.
//
// A flightGroup is safe for concurrent use and its zero value is ready to use.
type flightGroup struct {
	mu      sync.Mutex
	flights map[string]*flight
}

// flight is one in-progress (or just finished) coalesced execution.
type flight struct {
	done chan struct{}

	// result and err are written by the leader before done is closed and read
	// by waiters after receiving from done, which establishes happens-before.
	result *Response
	err    error
}

// do runs fn under single-flight semantics for key. The returned leader flag
// is true for the goroutine that executed fn; it is false for callers that
// joined an existing flight.
func (g *flightGroup) do(key string, fn func() (*Response, error)) (result *Response, err error, leader bool) {
	g.mu.Lock()
	if g.flights == nil {
		g.flights = make(map[string]*flight)
	}
	if f, ok := g.flights[key]; ok {
		g.mu.Unlock()
		<-f.done
		return f.result, f.err, false
	}

	f := &flight{done: make(chan struct{})}
	g.flights[key] = f
	g.mu.Unlock()

	// Always release waiters and drop the flight, even if fn panics.
	defer func() {
		g.mu.Lock()
		delete(g.flights, key)
		g.mu.Unlock()
		close(f.done)
	}()

	f.result, f.err = fn()
	return f.result, f.err, true
}
