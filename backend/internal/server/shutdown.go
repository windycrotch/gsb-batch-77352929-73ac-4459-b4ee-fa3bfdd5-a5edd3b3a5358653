// SPDX-License-Identifier: MIT

package server

import (
	"context"
	"errors"
	"net"
	"net/http"

	"github.com/JohanLindvall/HeapLeach/internal/config"
)

// BaseContext is installed as http.Server.BaseContext. Every request context
// derives from it, so canceling it when shutdown begins cancels the context
// handed to each handler — in particular the long-lived /api/events stream,
// whose select would otherwise wait on a frame or its 25s heartbeat.
//
// http.Server.Shutdown waits for in-flight handlers but does not cancel their
// contexts, which is why the stop sequence cancels this one itself.
func (s *Server) BaseContext() func(net.Listener) context.Context {
	return func(net.Listener) context.Context { return s.shutdownCtx }
}

// ShuttingDown reports whether the stop sequence has begun. The health probe
// reads it to answer unavailable the moment a stop signal is acted on.
func (s *Server) ShuttingDown() bool { return s.shutdown.Load() }

// ShutdownDone returns a channel closed once BeginShutdown has run. Tests use
// it to wait for the state flip without polling.
func (s *Server) ShutdownDone() <-chan struct{} { return s.shutdownDone }

// BeginShutdown puts the server into its stopping state exactly once:
//
//   - /api/health starts answering 503, so a deploy probe stops routing to
//     the process as soon as the signal arrives;
//   - the base request context is canceled, ending every SSE handler blocked
//     in its select;
//   - the manager closes every subscriber channel, ending streams that are
//     between frames or whose context cancellation is not yet observed.
//
// It is safe to call from a signal handler, a test and a second stop trigger
// concurrently or repeatedly: the sync.Once makes the side effects happen
// once and never panics on a closed channel.
func (s *Server) BeginShutdown() {
	s.shutdownOnce.Do(func() {
		s.shutdown.Store(true)
		s.shutdownCancel()
		s.mgr.CloseSubscribers()
		close(s.shutdownDone)
	})
}

// Shutdown runs the production stop sequence and is the same entry point the
// real-process acceptance harness exercises over real HTTP connections:
//
//  1. BeginShutdown signals health, request contexts and event channels; all
//     streams are therefore already unwinding before any draining happens.
//  2. http.Server.Shutdown waits for handlers up to config.ShutdownHTTPDrain.
//     A handler stuck on a write to a dead client cannot outlast the per-write
//     deadline; if the drain still expires, Close force-closes every
//     connection so the wait cannot stretch to the process budget.
//  3. The manager is closed for the final queue persistence and worker
//     wind-down. Its critical state write happens before workers are waited
//     on, so submitted jobs are not lost or rolled back by the stop.
//
// It is idempotent: a repeated trigger finds the server already closed and the
// manager's Close once consumed, and returns promptly without panicking. The
// caller's context additionally bounds the HTTP drain.
func (s *Server) Shutdown(ctx context.Context, httpSrv *http.Server) {
	s.BeginShutdown()

	if httpSrv != nil {
		drainCtx, cancel := context.WithTimeout(ctx, config.ShutdownHTTPDrain)
		err := httpSrv.Shutdown(drainCtx)
		cancel()
		switch {
		case err == nil:
			// Everything drained.
		case errors.Is(err, http.ErrServerClosed):
			// A second stop trigger reached an already-stopped server.
		case errors.Is(err, context.DeadlineExceeded):
			s.log.Warn("HTTP drain exceeded the stream budget; force-closing connections", "err", err)
			_ = httpSrv.Close()
		default:
			s.log.Warn("HTTP shutdown", "err", err)
			_ = httpSrv.Close()
		}
	}

	s.mgr.Close()
}
