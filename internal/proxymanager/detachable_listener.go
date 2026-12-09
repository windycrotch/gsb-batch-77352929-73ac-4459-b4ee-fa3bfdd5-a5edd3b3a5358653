// SPDX-FileCopyrightText: 2026 Paulo Almeida
// SPDX-License-Identifier: MIT

package proxymanager

import (
	"errors"
	"net"
	"sync"
	"time"
)

// detachableListener is a per-serve-loop VIEW over a long-lived acceptor.
//
// Closing a detachableListener detaches the local Serve/accept loop. On a
// Pause the underlying provider listener is merely suspended (its Accept
// gated until Resume); on a final destroy the underlying listener is closed
// and the port resource released. This is the primitive behind Pause/Resume
// with no stale listeners: the same provider listener is reused.
type detachableListener struct {
	acc   *acceptor
	addr  net.Addr
	conns chan net.Conn
	done  chan struct{}
	once  sync.Once
}

// Accept returns connections dispatched by the shared acceptor. Returns
// net.ErrClosed once the view is detached.
func (dl *detachableListener) Accept() (net.Conn, error) {
	select {
	case c := <-dl.conns:
		return c, nil
	case <-dl.done:
		return nil, net.ErrClosed
	}
}

// Close detaches this view from the acceptor. Whether the underlying
// listener is suspended or fully closed depends on the acceptor's mode.
func (dl *detachableListener) Close() error {
	dl.once.Do(func() {
		dl.acc.detach(dl)
		close(dl.done)
	})
	return nil
}

func (dl *detachableListener) Addr() net.Addr { return dl.addr }

// acceptor owns a single Accept loop over one provider-owned listener and
// dispatches accepted connections to the currently attached view.
//
// Two suspended states exist:
//
//   - paused=true  : Accept is gated (no new connections) but the
//     underlying listener stays open; Resume flips paused off and serving
//     resumes on the SAME listener with no recreation.
//   - destroyed    : the underlying listener is closed for real and its
//     port resource released.
//
// Exactly one feeder goroutine reads from the listener, eliminating the
// thundering-acceptor problem during Pause/Resume handovers.
type acceptor struct {
	inner net.Listener

	mu      sync.Mutex
	current *detachableListener
	paused  bool
	dead    bool

	// pausedCond wakes the feeder when serving resumes or the acceptor is
	// destroyed. Guarded by mu.
	pausedCond *sync.Cond
	// destroyCh is lazily allocated and closed once by destroy so blocked
	// backoff timers wake immediately.
	destroyCh   chan struct{}
	destroyOnce sync.Once
}

func newAcceptor(inner net.Listener) *acceptor {
	a := &acceptor{inner: inner}
	a.pausedCond = sync.NewCond(&a.mu)
	go a.feed()
	return a
}

// Addr exposes the underlying listener's address.
func (a *acceptor) Addr() net.Addr { return a.inner.Addr() }

// Accept satisfies net.Listener by lazily attaching a fresh view and
// delegating to it. Port handlers obtain views explicitly via newView, but
// implementing net.Listener keeps an acceptor usable anywhere an ordinary
// listener is expected.
func (a *acceptor) Accept() (net.Conn, error) {
	return a.newView().Accept()
}

// Close destroys the acceptor and the underlying listener.
func (a *acceptor) Close() error { return a.destroy() }

var (
	_ net.Listener = (*acceptor)(nil)
	_ net.Listener = (*detachableListener)(nil)
)

// newView creates and attaches a fresh serve-loop view, resuming Accept if
// the acceptor was paused. Any previously attached view is detached first.
func (a *acceptor) newView() *detachableListener {
	view := &detachableListener{
		acc:   a,
		addr:  a.inner.Addr(),
		conns: make(chan net.Conn),
		done:  make(chan struct{}),
	}

	a.mu.Lock()
	old := a.current
	a.current = view
	wasPaused := a.paused
	a.paused = false
	dead := a.dead
	a.mu.Unlock()

	// Wake a feeder that was gated in the paused state.
	if wasPaused {
		a.pausedCond.Broadcast()
	}
	if old != nil {
		_ = old.Close()
	}
	if dead {
		// Listener was destroyed before the view attached — fail every
		// Accept immediately instead of parking a serve loop forever.
		_ = view.Close()
	}
	return view
}

// detach clears the active view only if it is still the given one and
// suspends Accept while no view is attached. The underlying listener stays
// open so a later newView (Resume) can reuse it. A newer view (Resume after
// Pause) is never torn down by an old view's Close.
func (a *acceptor) detach(view *detachableListener) {
	a.mu.Lock()
	if a.current == view {
		a.current = nil
		a.paused = true
	}
	a.mu.Unlock()
}

// waitAcceptable blocks while the acceptor is paused and not destroyed. It
// returns true when Accept may proceed, false when the acceptor is gone.
func (a *acceptor) waitAcceptable() bool {
	a.mu.Lock()
	for a.paused && !a.dead {
		a.pausedCond.Wait()
	}
	dead := a.dead
	a.mu.Unlock()
	return !dead
}

// feed is the single goroutine reading from the underlying listener.
func (a *acceptor) feed() {
	retries := 0
	for {
		// Gate Accept while paused so the OS does not queue new
		// connections; a paused proxy must not accept new connections.
		if !a.waitAcceptable() {
			return
		}

		conn, err := a.inner.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			// Transient errors: the original tcpPort accept loop retried a
			// bounded number of times with linear backoff.
			retries++
			if retries > maxAcceptRetries {
				return
			}
			timer := time.NewTimer(time.Duration(retries) * acceptRetryInterval)
			select {
			case <-timer.C:
			case <-a.destroySignal():
				timer.Stop()
				return
			}
			continue
		}
		retries = 0

		a.mu.Lock()
		view := a.current
		dead := a.dead
		a.mu.Unlock()

		// No view attached (shouldn't normally happen while not paused) or
		// destroyed: refuse the connection.
		if view == nil || dead {
			conn.Close()
			continue
		}

		select {
		case view.conns <- conn:
		case <-view.done:
			// View detached while the handoff was blocked.
			conn.Close()
		}
	}
}

// destroySignal returns a channel closed when destroy runs. It lets the
// backoff timer in feed wake immediately on shutdown.
func (a *acceptor) destroySignal() <-chan struct{} {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.destroyCh == nil {
		a.destroyCh = make(chan struct{})
		if a.dead {
			close(a.destroyCh)
		}
	}
	return a.destroyCh
}

// acceptRetryInterval / maxAcceptRetries mirror the raw TCP port's accept
// loop backoff.
const (
	acceptRetryInterval = time.Second
	maxAcceptRetries    = 5
)

// destroy closes the underlying listener and releases the port resource.
// The feeder's next Accept returns net.ErrClosed and its goroutine exits.
// Idempotent.
func (a *acceptor) destroy() error {
	var err error
	a.destroyOnce.Do(func() {
		a.mu.Lock()
		view := a.current
		a.dead = true
		a.current = nil
		if a.destroyCh == nil {
			a.destroyCh = make(chan struct{})
		}
		close(a.destroyCh)
		a.mu.Unlock()
		a.pausedCond.Broadcast()

		if view != nil {
			_ = view.Close()
		}
		err = a.inner.Close()
	})
	if err != nil && !errors.Is(err, net.ErrClosed) {
		return err
	}
	return nil
}
