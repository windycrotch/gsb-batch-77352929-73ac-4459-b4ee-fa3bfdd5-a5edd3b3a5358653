// Package lifecycle provides process-wide readiness coordination so that
// shutdown can stop new work from being accepted while in-flight work drains.
package lifecycle

import "sync/atomic"

// Gate is a single-flight readiness switch. It starts open (accepting work)
// and can be closed exactly once during graceful shutdown. The implementation
// is lock-free on the hot path: Accept is an atomic load.
type Gate struct {
	closed atomic.Bool
}

// NewGate returns an open gate.
func NewGate() *Gate {
	return &Gate{}
}

// Accept reports whether new work may still be submitted.
func (g *Gate) Accept() bool {
	if g == nil {
		return true
	}
	return !g.closed.Load()
}

// Shutdown flips the gate to the rejecting state. It is safe to call multiple
// times; only the first call has an effect.
func (g *Gate) Shutdown() {
	if g != nil {
		g.closed.Store(true)
	}
}
