// Package sockd implements the lifecycle-aware SOCKS5 proxy core.
//
// The server splits accepted connections into two independently observable
// classes:
//
//   - pending connections: TCP connections whose SOCKS5 handshake / RFC1929
//     authentication / CONNECT request has not completed yet. They are never
//     counted as authenticated sessions and never delay shutdown; when a
//     drain starts they are closed immediately.
//   - sessions: connections that completed authentication and a successful
//     target dial + CONNECT reply. They stay fully usable while a drain is in
//     progress, are allowed to end naturally within the drain budget, and are
//     force-closed (and counted) once the budget expires.
//
// Shutdown is a bounded, observable state machine: enter draining (close the
// listener so the kernel refuses brand-new dials), tear down pending
// connections, wait for sessions with periodic progress logs, then force-close
// the survivors and wait for every serving goroutine to release its resources.
package sockd

import (
	"context"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/esrrhs/gohome/common"
	"github.com/esrrhs/gohome/loggo"
	"github.com/esrrhs/gohome/network"
)

const (
	// DefaultDrainTimeout is the budget granted to authenticated sessions to
	// finish naturally after the stop signal. Together with the short shutdown
	// grace it keeps the signal-to-exit time comfortably inside the 5s SLO.
	DefaultDrainTimeout = 3 * time.Second
	// DefaultDialTimeout bounds outbound target dials.
	DefaultDialTimeout = 10 * time.Second
	// DefaultSetupTimeout bounds the pre-establishment phase (method
	// selection, auth, CONNECT request and reply). A stalled client can never
	// pin a goroutine or a pending slot forever.
	DefaultSetupTimeout = 10 * time.Second
	// DefaultLogInterval is how often drain progress is logged.
	DefaultLogInterval = 500 * time.Millisecond
	// DefaultFinishGrace bounds the wait for serving goroutines to exit after
	// every socket has been closed. In practice they exit within milliseconds;
	// the bound is only a backstop so Shutdown can never hang.
	DefaultFinishGrace = 500 * time.Millisecond

	// socksRepConnectionRefused is RFC 1928 REP=0x05.
	socksRepConnectionRefused byte = 0x05
	// socksRepSuccess is RFC 1928 REP=0x00.
	socksRepSuccess byte = 0x00
)

// Config tunes the server timing. The zero value is replaced by Default*
// values via withDefaults.
type Config struct {
	// DrainTimeout is the maximum time Shutdown waits for authenticated
	// sessions to end naturally before force-closing the survivors.
	DrainTimeout time.Duration
	// DialTimeout bounds a single outbound target dial.
	DialTimeout time.Duration
	// SetupTimeout bounds handshake + request + reply on a new connection.
	SetupTimeout time.Duration
	// LogInterval controls drain progress log frequency.
	LogInterval time.Duration
	// FinishGrace bounds the final goroutine reclamation wait.
	FinishGrace time.Duration
}

func (c Config) withDefaults() Config {
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = DefaultDrainTimeout
	}
	if c.DialTimeout <= 0 {
		c.DialTimeout = DefaultDialTimeout
	}
	if c.SetupTimeout <= 0 {
		c.SetupTimeout = DefaultSetupTimeout
	}
	if c.LogInterval <= 0 {
		c.LogInterval = DefaultLogInterval
	}
	if c.FinishGrace <= 0 {
		c.FinishGrace = DefaultFinishGrace
	}
	return c
}

// Stats is a point-in-time, observable snapshot of server counters.
type Stats struct {
	// Accepted is the total number of TCP connections accepted.
	Accepted int64
	// Rejected counts connections refused/closed because draining had begun.
	Rejected int64
	// AuthFailed counts handshakes that failed authentication or protocol.
	AuthFailed int64
	// DialFailed counts target dials that failed after authentication.
	DialFailed int64
	// Completed counts authenticated sessions that ended naturally.
	Completed int64
	// ForcedClosed counts authenticated sessions still open when the drain
	// budget (or an immediate CloseNow) force-closed them.
	ForcedClosed int64
	// Active is the number of currently tracked authenticated sessions.
	Active int
	// Pending is the number of connections still in the setup phase.
	Pending int
}

// String renders the snapshot as stable key=value tokens suitable for log
// scraping and assertions.
func (s Stats) String() string {
	return "accepted=" + itoa(s.Accepted) +
		" rejected=" + itoa(s.Rejected) +
		" auth_failed=" + itoa(s.AuthFailed) +
		" dial_failed=" + itoa(s.DialFailed) +
		" completed=" + itoa(s.Completed) +
		" forced_closed=" + itoa(s.ForcedClosed) +
		" active=" + itoa(int64(s.Active)) +
		" pending=" + itoa(int64(s.Pending))
}

func itoa(n int64) string {
	return strconv.FormatInt(n, 10)
}

// session is one authenticated, established SOCKS5 session and every resource
// owned by it.
type session struct {
	client *net.TCPConn
	target net.Conn

	// dialCancel cancels an in-flight target dial so force-close unblocks it.
	dialCancel context.CancelFunc

	// forced is set when the session is terminated by the shutdown path rather
	// than by a natural end of the byte streams.
	forced atomic.Bool

	closeOnce sync.Once
}

// close releases every resource owned by the session exactly once. It is safe
// to call from the serving goroutine and from the shutdown path concurrently.
func (s *session) close() {
	s.closeOnce.Do(func() {
		if s.dialCancel != nil {
			s.dialCancel()
		}
		if s.target != nil {
			_ = s.target.Close()
		}
		if s.client != nil {
			_ = s.client.Close()
		}
	})
}

// Server is a SOCKS5 proxy with an observable, bounded graceful shutdown.
type Server struct {
	listener *net.TCPListener
	username string
	password string
	cfg      Config

	// mu guards draining and the two registries. Maps are never mutated
	// outside mu.
	mu       sync.Mutex
	draining bool
	pending  map[*net.TCPConn]struct{}
	sessions map[*session]struct{}

	// connWG tracks every accepted connection's handleConn goroutine so
	// finish can wait for full resource release.
	connWG sync.WaitGroup
	// sessionWG has one token per promoted (authenticated) session; the
	// drain wait uses it to notice natural completion of the whole cohort.
	sessionWG sync.WaitGroup

	// done is closed once Shutdown/CloseNow have fully reclaimed resources.
	done chan struct{}

	startOnce    sync.Once // starts the drain state machine exactly once
	finishOnce   sync.Once // closes done exactly once
	listenerOnce sync.Once
	forceOnce    sync.Once // force-close detaches/counts the cohort exactly once

	hardStop      atomic.Bool
	shutdownStart atomic.Int64 // unix nano, 0 until shutdown begins

	accepted     atomic.Int64
	rejected     atomic.Int64
	authFailed   atomic.Int64
	dialFailed   atomic.Int64
	completed    atomic.Int64
	forcedClosed atomic.Int64
}

// New wraps an already-bound TCP listener. The caller owns listener creation
// (and may rebind the same address after Done); the Server owns the listener
// lifecycle from Serve onwards and closes it during shutdown.
func New(listener *net.TCPListener, username, password string, cfg Config) *Server {
	return &Server{
		listener: listener,
		username: username,
		password: password,
		cfg:      cfg.withDefaults(),
		pending:  make(map[*net.TCPConn]struct{}),
		sessions: make(map[*session]struct{}),
		done:     make(chan struct{}),
	}
}

// Done is closed when the server has finished shutting down and all connection
// goroutines have released their resources (or the bounded reclamation grace
// elapsed).
func (s *Server) Done() <-chan struct{} { return s.done }

// Draining reports whether the server has entered the drain phase.
func (s *Server) Draining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// Stats returns a consistent snapshot of the observable counters.
func (s *Server) Stats() Stats {
	s.mu.Lock()
	st := Stats{Active: len(s.sessions), Pending: len(s.pending)}
	s.mu.Unlock()
	st.Accepted = s.accepted.Load()
	st.Rejected = s.rejected.Load()
	st.AuthFailed = s.authFailed.Load()
	st.DialFailed = s.dialFailed.Load()
	st.Completed = s.completed.Load()
	st.ForcedClosed = s.forcedClosed.Load()
	return st
}

// ActiveSessions returns the current number of authenticated sessions.
func (s *Server) ActiveSessions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.sessions)
}

// PendingConnections returns the current number of pre-auth connections.
func (s *Server) PendingConnections() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.pending)
}

// Serve accepts connections until the listener is closed by Shutdown or
// CloseNow. It returns nil on a deliberate listener close.
func (s *Server) Serve() error {
	for {
		conn, err := s.listener.AcceptTCP()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				loggo.Info("accept loop stopped: listener closed")
				return nil
			}
			loggo.Error("accept tcp error: %s", err)
			continue
		}

		s.accepted.Add(1)
		s.connWG.Add(1)
		go s.handleConn(conn)
	}
}

// Shutdown performs the bounded observable drain and blocks until the server
// has fully stopped. It is idempotent and safe for concurrent callers:
// repeat calls wait for the same shutdown to complete.
func (s *Server) Shutdown() {
	s.enterDraining()
	s.startOnce.Do(func() {
		s.shutdownStart.Store(time.Now().UnixNano())
		go s.runDrain()
	})
	<-s.done
}

// CloseNow aborts an in-progress drain and force-closes every pending
// connection and authenticated session immediately. It is safe to call before
// or concurrently with Shutdown (e.g. on a second stop signal). It blocks
// until the hard stop has been performed and resources reclaimed.
func (s *Server) CloseNow() {
	s.enterDraining()
	s.startOnce.Do(func() {
		s.shutdownStart.Store(time.Now().UnixNano())
		go s.runDrain()
	})
	s.hardStop.Store(true)
	s.forceCloseAll()
	s.finish()
	<-s.done
}

// enterDraining flips the drain flag and closes the listening socket exactly
// once. Closing the listener is the "stop accepting new connections" step:
// the kernel immediately refuses new TCP dials (connection refused / reset),
// which is an explicit rejection rather than a hang.
func (s *Server) enterDraining() {
	s.mu.Lock()
	s.draining = true
	s.mu.Unlock()
	s.listenerOnce.Do(func() {
		if err := s.listener.Close(); err != nil && !errors.Is(err, net.ErrClosed) {
			loggo.Error("close listener: %s", err)
		}
	})
}

// runDrain is the state machine executed once by the first shutdown trigger.
func (s *Server) runDrain() {
	s.enterDraining()

	// Pre-auth connections are not sessions: close them right away so they
	// neither count as active nor delay the exit.
	pending := s.detachPending()
	for _, c := range pending {
		_ = c.Close()
	}

	active := s.ActiveSessions()
	loggo.Info("drain started: active_sessions=%d pending_closed=%d drain_timeout=%s stats={%s}",
		active, len(pending), s.cfg.DrainTimeout, s.Stats())

	if active == 0 {
		loggo.Info("drain complete: no authenticated sessions to wait for")
		s.finish()
		return
	}

	gone := make(chan struct{})
	go func() {
		s.sessionWG.Wait()
		close(gone)
	}()

	ticker := time.NewTicker(s.cfg.LogInterval)
	defer ticker.Stop()
	budget := time.NewTimer(s.cfg.DrainTimeout)
	defer budget.Stop()

	for {
		select {
		case <-gone:
			if s.hardStop.Load() {
				loggo.Warn("drain ended by immediate close: force_closed_sessions=%d", s.forcedClosed.Load())
			} else {
				loggo.Info("drain completed naturally: sessions=%d elapsed=%s", active, s.elapsed())
			}
			s.finish()
			return
		case <-ticker.C:
			loggo.Info("drain progress: remaining_sessions=%d elapsed=%s budget=%s",
				s.ActiveSessions(), s.elapsed(), s.cfg.DrainTimeout)
		case <-budget.C:
			forced := s.forceCloseAll()
			// This is the required, scrapeable record of forced closures.
			loggo.Warn("drain budget %s exhausted: force-closed %d active authenticated sessions "+
				"(force_closed_sessions=%d); those clients observe connection close",
				s.cfg.DrainTimeout, forced, forced)
			s.finish()
			return
		}
	}
}

// detachPending snapshots and clears the pending registry under the lock.
func (s *Server) detachPending() []*net.TCPConn {
	s.mu.Lock()
	pending := make([]*net.TCPConn, 0, len(s.pending))
	for c := range s.pending {
		pending = append(pending, c)
	}
	s.pending = make(map[*net.TCPConn]struct{})
	s.mu.Unlock()
	return pending
}

// forceCloseAll detaches every still-tracked session and pending connection,
// closes their sockets/cancels dials, marks the sessions forced and increments
// the forced counter. The detach happens under the lock so concurrent
// invocations (deadline racing CloseNow) never double-count. It returns the
// cumulative number of force-closed authenticated sessions.
func (s *Server) forceCloseAll() int64 {
	s.forceOnce.Do(func() {
		s.mu.Lock()
		sessions := make([]*session, 0, len(s.sessions))
		for sess := range s.sessions {
			sessions = append(sessions, sess)
		}
		pending := make([]*net.TCPConn, 0, len(s.pending))
		for c := range s.pending {
			pending = append(pending, c)
		}
		// Detach first: a second force-close observes empty registries.
		s.sessions = make(map[*session]struct{})
		s.pending = make(map[*net.TCPConn]struct{})
		s.mu.Unlock()

		for _, c := range pending {
			_ = c.Close()
		}
		for _, sess := range sessions {
			sess.forced.Store(true)
			s.forcedClosed.Add(1)
			sess.close()
		}
	})
	return s.forcedClosed.Load()
}

// finish waits for all connection goroutines to exit (bounded) and closes
// Done exactly once.
func (s *Server) finish() {
	s.finishOnce.Do(func() {
		exited := make(chan struct{})
		go func() {
			s.connWG.Wait()
			close(exited)
		}()
		select {
		case <-exited:
		case <-time.After(s.cfg.FinishGrace):
			loggo.Error("shutdown: some connection goroutines did not exit within %s", s.cfg.FinishGrace)
		}
		loggo.Info("shutdown finished: elapsed=%s stats={%s}", s.elapsed(), s.Stats())
		close(s.done)
	})
}

func (s *Server) elapsed() time.Duration {
	start := s.shutdownStart.Load()
	if start == 0 {
		return 0
	}
	return time.Since(time.Unix(0, start))
}

func (s *Server) addPending(conn *net.TCPConn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return false
	}
	s.pending[conn] = struct{}{}
	return true
}

func (s *Server) removePending(conn *net.TCPConn) {
	s.mu.Lock()
	delete(s.pending, conn)
	s.mu.Unlock()
}

// promote moves an authenticated connection from the pending registry into the
// active session registry and acquires one sessionWG token. It fails if the
// drain started concurrently.
func (s *Server) promote(conn *net.TCPConn) (*session, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.pending, conn)
	if s.draining {
		return nil, false
	}
	sess := &session{client: conn}
	s.sessions[sess] = struct{}{}
	s.sessionWG.Add(1)
	return sess, true
}

// endSession removes a session from the registry, releases its WaitGroup token
// and closes all owned resources. Exactly one call per successful promote.
func (s *Server) endSession(sess *session) {
	s.mu.Lock()
	delete(s.sessions, sess)
	s.mu.Unlock()
	s.sessionWG.Done()
	sess.close()
}

// handleConn drives one accepted connection through handshake, authentication,
// request parsing, target dial and bidirectional transfer, guaranteeing
// cleanup on every path.
func (s *Server) handleConn(conn *net.TCPConn) {
	defer s.connWG.Done()
	defer func() {
		if r := recover(); r != nil {
			loggo.Error("sockd: connection handler panic: %v\n%s", r, common.DumpStacks())
		}
	}()
	defer conn.Close()

	remote := conn.RemoteAddr().String()

	// Phase 1: pre-authentication. Tracked as pending only; a drain in
	// progress means explicit rejection.
	if !s.addPending(conn) {
		s.rejected.Add(1)
		loggo.Info("reject new connection while draining: %s", remote)
		return
	}

	// Bound the setup phase so a client that never finishes the handshake or
	// request cannot pin the goroutine. The deadline is cleared once the
	// session is established and streaming begins.
	_ = conn.SetDeadline(time.Now().Add(s.cfg.SetupTimeout))

	if err := network.Sock5HandshakeBy(conn, s.username, s.password); err != nil {
		s.removePending(conn)
		if s.Draining() {
			// The shutdown path closed this socket; do not mislabel it as an
			// authentication failure.
			s.rejected.Add(1)
			loggo.Debug("pending connection closed by drain: %s", remote)
		} else {
			s.authFailed.Add(1)
			loggo.Info("socks5 handshake/auth failed from %s: %s", remote, err)
		}
		return
	}

	// Phase 2: authenticated -> active session. This is the only registry the
	// drain waits on.
	sess, ok := s.promote(conn)
	if !ok {
		s.rejected.Add(1)
		loggo.Info("drain started during authentication, rejecting %s", remote)
		return
	}

	_, targetAddr, err := network.Sock5GetRequest(conn)
	if err != nil {
		loggo.Info("socks5 CONNECT request from %s failed: %s", remote, err)
		s.endSession(sess)
		return
	}

	// Phase 3: dial the target with a bounded, cancelable dial so a drain
	// force-close during dial unblocks immediately.
	ctx, cancel := context.WithCancel(context.Background())
	sess.dialCancel = cancel
	dialer := net.Dialer{Timeout: s.cfg.DialTimeout}
	target, err := dialer.DialContext(ctx, "tcp", targetAddr)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			s.dialFailed.Add(1)
			loggo.Info("dial target %s for client %s failed: %s", targetAddr, remote, err)
		}
		// RFC 1928 failure reply; best effort (the socket may already be
		// closed by the shutdown path).
		_ = network.Sock5SendConnectReply(conn, socksRepConnectionRefused, "0.0.0.0:0")
		s.endSession(sess)
		return
	}
	sess.target = target

	// Setup complete: remove the setup deadline so long-lived sessions are
	// not cut by it; the drain budget governs their lifetime from here.
	_ = conn.SetDeadline(time.Time{})

	if err := network.Sock5SendConnectReply(conn, socksRepSuccess, target.LocalAddr().String()); err != nil {
		loggo.Info("send CONNECT success reply to %s failed: %s", remote, err)
		s.endSession(sess)
		return
	}

	loggo.Debug("socks5 session established %s -> %s (active=%d)", remote, targetAddr, s.ActiveSessions())

	// Phase 4: bidirectional byte pumping until a side closes or the shutdown
	// path force-closes the session.
	s.stream(sess)

	if sess.forced.Load() {
		loggo.Debug("socks5 session terminated by force-close %s -> %s", remote, targetAddr)
	} else {
		s.completed.Add(1)
		loggo.Debug("socks5 session ended naturally %s -> %s", remote, targetAddr)
	}
	s.endSession(sess)
}

// stream pumps bytes in both directions and returns once both copy loops have
// ended. Closing either end unblocks the opposite copy through the closed
// peer; sess.close is the idempotent backstop used by endSession.
func (s *Server) stream(sess *session) {
	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		defer func() {
			if r := recover(); r != nil {
				loggo.Error("sockd: client->target pump panic: %v\n%s", r, common.DumpStacks())
			}
		}()
		_, _ = io.Copy(sess.target, sess.client)
		_ = sess.target.Close()
	}()

	go func() {
		defer wg.Done()
		defer func() {
			if r := recover(); r != nil {
				loggo.Error("sockd: target->client pump panic: %v\n%s", r, common.DumpStacks())
			}
		}()
		_, _ = io.Copy(sess.client, sess.target)
		_ = sess.client.Close()
	}()

	wg.Wait()
}
