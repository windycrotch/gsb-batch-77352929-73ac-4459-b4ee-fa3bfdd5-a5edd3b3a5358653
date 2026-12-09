package sockd

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/esrrhs/gohome/loggo"
	"github.com/esrrhs/gohome/network"
)

func TestMain(m *testing.M) {
	// Keep test runs quiet and avoid dropping default_*.log files into the
	// package directory; milestone logs are still emitted to stdout with -v.
	loggo.Ini(loggo.Config{
		Level:      loggo.LEVEL_INFO,
		Prefix:     "sockd-test",
		NoLogFile:  true,
		NoPrint:    false,
		NoLogColor: true,
	})
	m.Run()
}

// ---------------------------------------------------------------------------
// Test targets and client helpers
// ---------------------------------------------------------------------------

// startEchoServer starts a TCP echo target.
func startEchoServer(t *testing.T) (net.Listener, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("echo listen: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln, ln.Addr().String()
}

// startHoldServer accepts connections and keeps them open while draining any
// incoming bytes, simulating long-lived in-flight sessions.
func startHoldServer(t *testing.T) (net.Listener, string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("hold listen: %v", err)
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 64)
				for {
					if _, err := c.Read(buf); err != nil {
						return
					}
				}
			}(c)
		}
	}()
	t.Cleanup(func() { _ = ln.Close() })
	return ln, ln.Addr().String()
}

// startServer boots a Server on a random loopback port and shuts it down when
// the test ends.
func startServer(t *testing.T, user, password string, cfg Config) (*Server, string) {
	t.Helper()
	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("resolve: %v", err)
	}
	ln, err := net.ListenTCP("tcp", addr)
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := New(ln, user, password, cfg)
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		srv.Shutdown()
		<-srv.Done()
	})
	return srv, ln.Addr().String()
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %s: %s", timeout, msg)
}

func waitDraining(t *testing.T, srv *Server) {
	t.Helper()
	waitFor(t, 2*time.Second, srv.Draining, "server never entered draining state")
}

// socks5Connect performs a full SOCKS5 client handshake (optionally RFC1929
// auth) and CONNECT to targetAddr, returning the established tunnel.
func socks5Connect(proxyAddr, targetAddr, user, password string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		return nil, err
	}

	if user != "" || password != "" {
		if _, err := conn.Write([]byte{0x05, 0x01, 0x02}); err != nil {
			conn.Close()
			return nil, err
		}
		resp := make([]byte, 2)
		if _, err := io.ReadFull(conn, resp); err != nil {
			conn.Close()
			return nil, err
		}
		if resp[0] != 0x05 || resp[1] != 0x02 {
			conn.Close()
			return nil, fmt.Errorf("unexpected method response: %v", resp)
		}
		buf := []byte{0x01, byte(len(user))}
		buf = append(buf, []byte(user)...)
		buf = append(buf, byte(len(password)))
		buf = append(buf, []byte(password)...)
		if _, err := conn.Write(buf); err != nil {
			conn.Close()
			return nil, err
		}
		authResp := make([]byte, 2)
		if _, err := io.ReadFull(conn, authResp); err != nil {
			conn.Close()
			return nil, err
		}
		if authResp[1] != 0x00 {
			conn.Close()
			return nil, fmt.Errorf("authentication failed status=%d", authResp[1])
		}
	} else {
		if _, err := conn.Write([]byte{0x05, 0x01, 0x00}); err != nil {
			conn.Close()
			return nil, err
		}
		resp := make([]byte, 2)
		if _, err := io.ReadFull(conn, resp); err != nil {
			conn.Close()
			return nil, err
		}
		if resp[0] != 0x05 || resp[1] != 0x00 {
			conn.Close()
			return nil, fmt.Errorf("unexpected method response: %v", resp)
		}
	}

	host, portStr, err := net.SplitHostPort(targetAddr)
	if err != nil {
		conn.Close()
		return nil, err
	}
	var port int
	fmt.Sscanf(portStr, "%d", &port)
	ip := net.ParseIP(host)
	var req []byte
	if ip4 := ip.To4(); ip4 != nil {
		req = []byte{0x05, 0x01, 0x00, network.Socks5AtypIP4}
		req = append(req, ip4...)
	} else {
		req = []byte{0x05, 0x01, 0x00, network.Socks5AtypDomain, byte(len(host))}
		req = append(req, []byte(host)...)
	}
	req = append(req, byte(port>>8), byte(port&0xff))

	if _, err := conn.Write(req); err != nil {
		conn.Close()
		return nil, err
	}
	reply := make([]byte, 10)
	if _, err := io.ReadFull(conn, reply); err != nil {
		conn.Close()
		return nil, fmt.Errorf("read connect reply: %w", err)
	}
	if reply[1] != 0x00 {
		conn.Close()
		return nil, fmt.Errorf("connect failed code=%d", reply[1])
	}
	return conn, nil
}

func echoRoundTrip(t *testing.T, c net.Conn, msg []byte) {
	t.Helper()
	if _, err := c.Write(msg); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatalf("read echo: %v", err)
	}
	if !bytes.Equal(buf, msg) {
		t.Fatalf("echo mismatch: got %q want %q", buf, msg)
	}
}

// dial200 establishes n authenticated sessions concurrently and returns the
// clients (nil entries mean failure; the test fails via t.Errorf).
func dial200(t *testing.T, proxyAddr, targetAddr, user, password string, n int) []net.Conn {
	t.Helper()
	clients := make([]net.Conn, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			c, err := socks5Connect(proxyAddr, targetAddr, user, password)
			if err != nil {
				t.Errorf("session %d connect failed: %v", id, err)
				return
			}
			clients[id] = c
		}(i)
	}
	wg.Wait()
	for i, c := range clients {
		if c == nil {
			t.Fatalf("session %d was not established", i)
		}
	}
	return clients
}

// expectClosed asserts a connection observes an actual close/reset within d.
func expectClosed(t *testing.T, c net.Conn, d time.Duration, label string) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(d))
	buf := make([]byte, 1)
	if _, err := c.Read(buf); err == nil {
		t.Fatalf("%s: client did not observe connection close", label)
	}
}

// ---------------------------------------------------------------------------
// Functional paths
// ---------------------------------------------------------------------------

func TestSockdNoAuthEcho(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	_, proxyAddr := startServer(t, "", "", Config{})
	c, err := socks5Connect(proxyAddr, echoAddr, "", "")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()
	echoRoundTrip(t, c, []byte("no-auth drain core"))
}

func TestSockdAuthSuccessEcho(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{})
	c, err := socks5Connect(proxyAddr, echoAddr, "alice", "secret123")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()
	echoRoundTrip(t, c, []byte("authenticated drain core"))
	if got := srv.Stats().Active; got != 1 {
		t.Fatalf("active=%d want 1", got)
	}
}

func TestSockdAuthFailureCountedAndClean(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{})

	if _, err := socks5Connect(proxyAddr, echoAddr, "alice", "wrong"); err == nil {
		t.Fatal("expected auth failure, got success")
	}
	waitFor(t, 2*time.Second, func() bool { return srv.Stats().AuthFailed == 1 }, "authFailed=1")
	st := srv.Stats()
	if st.Active != 0 || st.Pending != 0 {
		t.Fatalf("auth failure leaked state: %+v", st)
	}

	// Garbage bytes that fail the protocol parse also count as auth/handshake
	// failures and must not leave a pending slot.
	raw, err := net.DialTimeout("tcp", proxyAddr, time.Second)
	if err != nil {
		t.Fatalf("raw dial: %v", err)
	}
	if _, err := raw.Write([]byte{0x09, 0x01, 0x00}); err != nil {
		t.Fatalf("raw write: %v", err)
	}
	_ = raw.Close()
	waitFor(t, 2*time.Second, func() bool { return srv.Stats().AuthFailed >= 2 }, "authFailed>=2")
	if st := srv.Stats(); st.Active != 0 || st.Pending != 0 {
		t.Fatalf("protocol failure leaked state: %+v", st)
	}
}

func TestSockdDialFailureNoLeak(t *testing.T) {
	// A listener that is immediately closed yields a guaranteed dead target.
	deadLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("dead listener: %v", err)
	}
	deadAddr := deadLn.Addr().String()
	_ = deadLn.Close()

	srv, proxyAddr := startServer(t, "", "", Config{})
	if _, err := socks5Connect(proxyAddr, deadAddr, "", ""); err == nil {
		t.Fatal("expected CONNECT failure for dead target")
	}
	waitFor(t, 2*time.Second, func() bool { return srv.Stats().DialFailed == 1 }, "dialFailed=1")
	st := srv.Stats()
	if st.DialFailed != 1 || st.Active != 0 || st.Pending != 0 {
		t.Fatalf("dial failure leaked resources: %+v", st)
	}

	// Shutdown must return immediately with no sessions.
	start := time.Now()
	srv.Shutdown()
	if d := time.Since(start); d > time.Second {
		t.Fatalf("shutdown after dial failure took %s", d)
	}
}

func TestSockdConcurrentFunctional(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	_, proxyAddr := startServer(t, "", "", Config{})
	const n = 50
	clients := dial200(t, proxyAddr, echoAddr, "", "", n)
	var wg sync.WaitGroup
	for i, c := range clients {
		wg.Add(1)
		go func(id int, cc net.Conn) {
			defer wg.Done()
			msg := []byte(fmt.Sprintf("concurrent-%d", id))
			echoRoundTrip(t, cc, msg)
		}(i, c)
	}
	wg.Wait()
	for _, c := range clients {
		_ = c.Close()
	}
}

// ---------------------------------------------------------------------------
// Drain semantics
// ---------------------------------------------------------------------------

// TestDrain200ForceCloseWithinBudget is the headline SLO: 200 authenticated
// idle sessions against a hold target, default drain budget, stop-to-exit
// must be <=5s, exactly 200 sessions are counted force-closed and every client
// observes the close.
func TestDrain200ForceCloseWithinBudget(t *testing.T) {
	_, holdAddr := startHoldServer(t)
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{}) // defaults: 3s budget

	const n = 200
	clients := dial200(t, proxyAddr, holdAddr, "alice", "secret123", n)
	waitFor(t, 2*time.Second, func() bool { return srv.ActiveSessions() == n }, "200 active sessions")

	start := time.Now()
	srv.Shutdown()
	elapsed := time.Since(start)
	t.Logf("Shutdown with %d idle sessions took %s (forced=%d)", n, elapsed, srv.Stats().ForcedClosed)
	if elapsed > 5*time.Second {
		t.Fatalf("stop-to-exit %s exceeds 5s budget", elapsed)
	}

	st := srv.Stats()
	if st.ForcedClosed != n {
		t.Fatalf("forced_closed=%d want %d (stats=%s)", st.ForcedClosed, n, st)
	}
	if st.Active != 0 || st.Pending != 0 {
		t.Fatalf("registries not empty after drain: %s", st)
	}
	for i, c := range clients {
		expectClosed(t, c, 2*time.Second, fmt.Sprintf("client %d", i))
		_ = c.Close()
	}
}

// TestDrain200NaturalCompletion: sessions stay usable during the drain,
// traffic still flows, and when clients close the drain converges with zero
// forced closures and exactly 200 completions.
func TestDrain200NaturalCompletion(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{
		DrainTimeout: 10 * time.Second,
	})
	const n = 200
	clients := dial200(t, proxyAddr, echoAddr, "alice", "secret123", n)
	waitFor(t, 2*time.Second, func() bool { return srv.ActiveSessions() == n }, "200 active sessions")

	done := make(chan struct{})
	go func() {
		srv.Shutdown()
		close(done)
	}()
	waitDraining(t, srv)

	// Authenticated sessions must remain fully usable while draining.
	for i, c := range clients {
		echoRoundTrip(t, c, []byte(fmt.Sprintf("drain-traffic-%03d", i)))
	}

	for _, c := range clients {
		_ = c.Close()
	}
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("drain did not converge within 5s after clients closed")
	}

	st := srv.Stats()
	if st.ForcedClosed != 0 {
		t.Fatalf("expected no forced closures, got %d", st.ForcedClosed)
	}
	if st.Completed != n {
		t.Fatalf("completed=%d want %d", st.Completed, n)
	}
	if st.Active != 0 || st.Pending != 0 {
		t.Fatalf("resources leaked after natural drain: %s", st)
	}
}

// TestDrainRejectsNewConnections: once draining starts, new TCP/SOCKS
// connections must fail fast and explicitly (kernel refusal or immediate
// socket close), never hang for the drain budget.
func TestDrainRejectsNewConnections(t *testing.T) {
	_, holdAddr := startHoldServer(t)
	srv, proxyAddr := startServer(t, "", "", Config{DrainTimeout: 500 * time.Millisecond})

	long, err := socks5Connect(proxyAddr, holdAddr, "", "")
	if err != nil {
		t.Fatalf("long session: %v", err)
	}
	defer long.Close()
	waitFor(t, 2*time.Second, func() bool { return srv.ActiveSessions() == 1 }, "one active session")

	go srv.Shutdown()
	waitDraining(t, srv)

	for attempt := 0; attempt < 8; attempt++ {
		dialStart := time.Now()
		c, dialErr := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
		if dialErr != nil {
			if d := time.Since(dialStart); d > 2*time.Second {
				t.Fatalf("attempt %d: kernel refusal took %s", attempt, d)
			}
			continue // immediate explicit refusal
		}
		// Dial landed in the accept/backlog path: the server must close the
		// socket without ever answering the SOCKS handshake.
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := io.ReadFull(c, make([]byte, 2)); err == nil {
			_ = c.Close()
			t.Fatalf("attempt %d: new connection was serviced during drain", attempt)
		}
		_ = c.Close()
	}

	if got := srv.ActiveSessions(); got != 1 {
		t.Fatalf("existing session must stay tracked during drain, active=%d", got)
	}
}

// TestPendingHandshakesDoNotBlockExit: connections stuck mid-handshake are
// pending (not sessions), are closed by the drain and cannot delay exit.
func TestPendingHandshakesDoNotBlockExit(t *testing.T) {
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{DrainTimeout: 2 * time.Second})
	const n = 10
	raw := make([]net.Conn, n)
	for i := 0; i < n; i++ {
		c, err := net.DialTimeout("tcp", proxyAddr, 2*time.Second)
		if err != nil {
			t.Fatalf("raw dial %d: %v", i, err)
		}
		raw[i] = c
	}
	waitFor(t, 2*time.Second, func() bool { return srv.PendingConnections() == n }, "10 pending")

	start := time.Now()
	srv.Shutdown()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("pending connections delayed shutdown by %s", d)
	}
	st := srv.Stats()
	if st.Active != 0 || st.Pending != 0 {
		t.Fatalf("pending state leaked: %s", st)
	}
	for i, c := range raw {
		expectClosed(t, c, 2*time.Second, fmt.Sprintf("pending %d", i))
		_ = c.Close()
	}
}

// TestPortReusableImmediately: after Shutdown the exact listen address can be
// rebound by a fresh Server and serve traffic again.
func TestPortReusableImmediately(t *testing.T) {
	_, echoAddr := startEchoServer(t)

	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.ListenTCP("tcp", addr)
	if err != nil {
		t.Fatalf("initial listen: %v", err)
	}
	bound := ln.Addr().String()
	srv := New(ln, "", "", Config{})
	go func() { _ = srv.Serve() }()

	c, err := socks5Connect(bound, echoAddr, "", "")
	if err != nil {
		t.Fatalf("pre-restart connect: %v", err)
	}
	echoRoundTrip(t, c, []byte("before restart"))
	_ = c.Close()

	srv.Shutdown()
	<-srv.Done()

	rebindAddr, err := net.ResolveTCPAddr("tcp", bound)
	if err != nil {
		t.Fatal(err)
	}
	ln2, err := net.ListenTCP("tcp", rebindAddr)
	if err != nil {
		t.Fatalf("port %s not released for immediate rebind: %v", bound, err)
	}
	srv2 := New(ln2, "", "", Config{})
	go func() { _ = srv2.Serve() }()
	t.Cleanup(func() { srv2.Shutdown(); <-srv2.Done() })

	c2, err := socks5Connect(bound, echoAddr, "", "")
	if err != nil {
		t.Fatalf("post-restart connect: %v", err)
	}
	defer c2.Close()
	echoRoundTrip(t, c2, []byte("after restart"))
}

// TestFirstByteP95Latency checks the establishment-to-first-response latency
// distribution on localhost against the 200ms SLO.
func TestFirstByteP95Latency(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	_, proxyAddr := startServer(t, "", "", Config{})

	const samples = 100
	lat := make([]time.Duration, samples)
	for i := 0; i < samples; i++ {
		payload := []byte(fmt.Sprintf("latency-probe-%02d", i))
		start := time.Now()
		c, err := socks5Connect(proxyAddr, echoAddr, "", "")
		if err != nil {
			t.Fatalf("sample %d connect: %v", i, err)
		}
		if _, err := c.Write(payload); err != nil {
			t.Fatalf("sample %d write: %v", i, err)
		}
		buf := make([]byte, len(payload))
		if _, err := io.ReadFull(c, buf); err != nil {
			t.Fatalf("sample %d read: %v", i, err)
		}
		lat[i] = time.Since(start)
		_ = c.Close()
	}
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[samples*95/100]
	t.Logf("latency min=%s p50=%s p95=%s max=%s", lat[0], lat[samples/2], p95, lat[samples-1])
	if p95 >= 200*time.Millisecond {
		t.Fatalf("P95 latency %s exceeds 200ms", p95)
	}
}

// TestConcurrent200AuthenticatedP95 checks the latency SLO under the exact
// 200-session concurrency of the rollout scenario.
func TestConcurrent200AuthenticatedP95(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	_, proxyAddr := startServer(t, "alice", "secret123", Config{})

	const n = 200
	lat := make([]time.Duration, n)
	var wg sync.WaitGroup
	startAll := make(chan struct{})
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			<-startAll
			payload := []byte(fmt.Sprintf("c%d", id))
			start := time.Now()
			c, err := socks5Connect(proxyAddr, echoAddr, "alice", "secret123")
			if err != nil {
				t.Errorf("concurrent %d connect: %v", id, err)
				return
			}
			defer c.Close()
			if _, err := c.Write(payload); err != nil {
				t.Errorf("concurrent %d write: %v", id, err)
				return
			}
			buf := make([]byte, len(payload))
			if _, err := io.ReadFull(c, buf); err != nil {
				t.Errorf("concurrent %d read: %v", id, err)
				return
			}
			lat[id] = time.Since(start)
		}(i)
	}
	close(startAll)
	wg.Wait()

	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	p95 := lat[n*95/100]
	t.Logf("200-concurrent auth latency min=%s p50=%s p95=%s max=%s", lat[0], lat[n/2], p95, lat[n-1])
	if p95 >= 200*time.Millisecond {
		t.Fatalf("concurrent P95 latency %s exceeds 200ms", p95)
	}
}

// TestShutdownIdempotent ensures repeated concurrent Shutdown calls share one
// drain and never force-close sessions that ended naturally.
func TestShutdownIdempotent(t *testing.T) {
	_, echoAddr := startEchoServer(t)
	srv, proxyAddr := startServer(t, "", "", Config{DrainTimeout: 2 * time.Second})

	c, err := socks5Connect(proxyAddr, echoAddr, "", "")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	var wg sync.WaitGroup
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			srv.Shutdown()
		}()
	}
	_ = c.Close()
	wg.Wait()

	st := srv.Stats()
	if st.ForcedClosed != 0 {
		t.Fatalf("repeated Shutdown must not force-close, stats=%s", st)
	}
	if st.Completed != 1 {
		t.Fatalf("completed=%d want 1", st.Completed)
	}
}

// TestCloseNowHardStop verifies the second-signal path terminates a long drain
// immediately and clients observe the close.
func TestCloseNowHardStop(t *testing.T) {
	_, holdAddr := startHoldServer(t)
	srv, proxyAddr := startServer(t, "", "", Config{DrainTimeout: 10 * time.Second})

	c, err := socks5Connect(proxyAddr, holdAddr, "", "")
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer c.Close()
	waitFor(t, 2*time.Second, func() bool { return srv.ActiveSessions() == 1 }, "one active")

	go srv.Shutdown()
	waitDraining(t, srv)

	start := time.Now()
	srv.CloseNow()
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("CloseNow took %s", d)
	}
	if srv.Stats().ForcedClosed < 1 {
		t.Fatalf("expected forced closure, stats=%s", srv.Stats())
	}
	expectClosed(t, c, 2*time.Second, "CloseNow client")
}

// TestDrainWithAuthFailureAndSessionMix exercises a mixed cohort: auth
// failures, pending stalls and one real session must all be reclaimed without
// blocking shutdown.
func TestDrainMixedCohort(t *testing.T) {
	_, holdAddr := startHoldServer(t)
	srv, proxyAddr := startServer(t, "alice", "secret123", Config{DrainTimeout: 300 * time.Millisecond})

	// One valid authenticated session.
	good, err := socks5Connect(proxyAddr, holdAddr, "alice", "secret123")
	if err != nil {
		t.Fatalf("good session: %v", err)
	}
	// One bad-auth connection.
	if _, err := socks5Connect(proxyAddr, holdAddr, "alice", "bad"); err == nil {
		t.Fatal("expected auth failure")
	}
	// Three stalled raw connections.
	var raw []net.Conn
	for i := 0; i < 3; i++ {
		c, err := net.DialTimeout("tcp", proxyAddr, time.Second)
		if err != nil {
			t.Fatalf("raw dial: %v", err)
		}
		raw = append(raw, c)
	}
	waitFor(t, 2*time.Second, func() bool {
		return srv.ActiveSessions() == 1 && srv.PendingConnections() == 3
	}, "mixed registry state")

	start := time.Now()
	srv.Shutdown()
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("mixed drain took %s", d)
	}
	st := srv.Stats()
	if st.ForcedClosed != 1 {
		t.Fatalf("forced_closed=%d want 1: %s", st.ForcedClosed, st)
	}
	if st.AuthFailed < 1 {
		t.Fatalf("authFailed=%d want >=1", st.AuthFailed)
	}
	if st.Active != 0 || st.Pending != 0 {
		t.Fatalf("leaked mixed state: %s", st)
	}
	expectClosed(t, good, 2*time.Second, "good session")
	for i, c := range raw {
		expectClosed(t, c, 2*time.Second, fmt.Sprintf("raw %d", i))
		_ = c.Close()
	}
	_ = good.Close()
}
