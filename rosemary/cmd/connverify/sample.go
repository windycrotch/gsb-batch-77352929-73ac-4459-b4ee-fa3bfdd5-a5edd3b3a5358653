// Command connverify is a self-contained, reproducible verification sample
// for the connectlimit package. It starts a real TCP echo "target service"
// and a real TCP "forwarding proxy" whose establishment path uses the
// production connectlimit.Manager with the same acquire -> establish
// (agent dial round-trip) -> release-at-establishment -> bridge sequence used
// by rosemary's forward handlers, then drives concurrency, timeout and
// lifecycle scenarios against real sockets.
//
// Run from the rosemary module root:
//
//	go run ./cmd/connverify
//	go run -race ./cmd/connverify
package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blue0x1/rosemary/rosemary/connectlimit"
)

// ---- counting connection wrapper (open-socket accounting) ----

type countedConn struct {
	net.Conn
	once sync.Once
	open *atomic.Int64
}

func (c *countedConn) Close() error {
	c.once.Do(func() { c.open.Add(-1) })
	return c.Conn.Close()
}

// ---- target service: a tiny protocol echo server ----
//
// Protocol (newline framed): client sends "PING <seq>\n", the target replies
// "PONG <seq>\n". It also counts accepted/open connections so tests can prove
// every socket is closed after teardown.

type targetService struct {
	ln        net.Listener
	addr      string
	openConns atomic.Int64
	accepts   atomic.Int64
	wg        sync.WaitGroup
	closeOnce sync.Once
}

func startTargetService() (*targetService, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	t := &targetService{ln: ln, addr: ln.Addr().String()}
	go t.acceptLoop()
	return t, nil
}

func (t *targetService) hostPort() (string, int) {
	h, p, _ := net.SplitHostPort(t.addr)
	port, _ := strconv.Atoi(p)
	return h, port
}

func (t *targetService) acceptLoop() {
	for {
		c, err := t.ln.Accept()
		if err != nil {
			return
		}
		t.accepts.Add(1)
		t.openConns.Add(1)
		cc := &countedConn{Conn: c, open: &t.openConns}
		t.wg.Add(1)
		go t.serve(cc)
	}
}

func (t *targetService) serve(c net.Conn) {
	defer t.wg.Done()
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if line != "" {
			seq := ""
			if n, scanErr := fmt.Sscanf(line, "PING %s", &seq); scanErr == nil && n == 1 {
				if _, werr := c.Write([]byte("PONG " + seq + "\n")); werr != nil {
					return
				}
			} else if _, werr := c.Write([]byte(line)); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

func (t *targetService) close() {
	t.closeOnce.Do(func() { _ = t.ln.Close() })
	t.wg.Wait()
}

// ---- dial gate: simulates the agent-side establishment round trip ----
//
// The dialer opens a REAL TCP connection to the target (so socket accounting
// is meaningful) and then optionally blocks on a gate/context to model a
// slow or stuck agent dial. inFlight counts establishments currently inside
// the dial phase (i.e. holding a limiter lease).

type dialGate struct {
	releaseOnce sync.Once
	ch          chan struct{}
	inFlight    atomic.Int64
	maxInFlight atomic.Int64
}

func newDialGate() *dialGate {
	return &dialGate{ch: make(chan struct{})}
}

func (g *dialGate) release() {
	g.releaseOnce.Do(func() { close(g.ch) })
}

func (g *dialGate) dial(ctx context.Context, host string, port int) (net.Conn, error) {
	cur := g.inFlight.Add(1)
	for {
		mx := g.maxInFlight.Load()
		if cur > mx {
			g.maxInFlight.CompareAndSwap(mx, cur)
		} else {
			break
		}
	}
	defer g.inFlight.Add(-1)

	d := net.Dialer{Timeout: 5 * time.Second}
	c, err := d.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
	if err != nil {
		return nil, err
	}
	// Model the agent spending time dialing / waiting for connect_response.
	select {
	case <-g.ch:
		return c, nil
	case <-ctx.Done():
		_ = c.Close()
		return nil, ctx.Err()
	}
}

// ---- latency recorder (handler-side first byte) ----

type latencyRecorder struct {
	mu      sync.Mutex
	samples []time.Duration
}

func (r *latencyRecorder) add(d time.Duration) {
	r.mu.Lock()
	r.samples = append(r.samples, d)
	r.mu.Unlock()
}

func (r *latencyRecorder) snapshot() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]time.Duration, len(r.samples))
	copy(out, r.samples)
	return out
}

// firstByteWriter records the time of the first Write.
type firstByteWriter struct {
	w    io.Writer
	once sync.Once
	t0   time.Time
	rec  *latencyRecorder
}

func (f *firstByteWriter) Write(p []byte) (int, error) {
	f.once.Do(func() { f.rec.add(time.Since(f.t0)) })
	return f.w.Write(p)
}

// ---- sample proxy front-end ----
//
// Mirrors the establishment structure of rosemary's forward handlers
// (handleReverseForwardConn / socks5AgentTunnel / handleProxyConnection),
// but speaks the harness line protocol and uses the real connectlimit
// Manager.

type proxyServer struct {
	ln             net.Listener
	addr           string
	manager        *connectlimit.Manager
	agentID        string
	targetHost     string
	targetPort     int
	dial           func(ctx context.Context, host string, port int) (net.Conn, error)
	openClients    atomic.Int64
	activeHandlers atomic.Int64
	handlerWG      sync.WaitGroup
	firstByte      *latencyRecorder
	closeOnce      sync.Once
}

// startProxy boots the sample proxy. dial may be nil (direct fast dial).
func startProxy(mgr *connectlimit.Manager, agentID, targetHost string, targetPort int, dial func(context.Context, string, int) (net.Conn, error), rec *latencyRecorder) (*proxyServer, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	p := &proxyServer{
		ln:         ln,
		addr:       ln.Addr().String(),
		manager:    mgr,
		agentID:    agentID,
		targetHost: targetHost,
		targetPort: targetPort,
		dial:       dial,
		firstByte:  rec,
	}
	if p.dial == nil {
		p.dial = func(ctx context.Context, host string, port int) (net.Conn, error) {
			d := net.Dialer{Timeout: 5 * time.Second}
			return d.DialContext(ctx, "tcp", net.JoinHostPort(host, strconv.Itoa(port)))
		}
	}
	go p.acceptLoop()
	return p, nil
}

func (p *proxyServer) close() {
	p.closeOnce.Do(func() { _ = p.ln.Close() })
}

func (p *proxyServer) listenAddr() string { return p.addr }

func (p *proxyServer) acceptLoop() {
	for {
		c, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.openClients.Add(1)
		p.activeHandlers.Add(1)
		p.handlerWG.Add(1)
		cc := &countedConn{Conn: c, open: &p.openClients}
		go p.handleClient(cc)
	}
}

func (p *proxyServer) handleClient(client net.Conn) {
	defer p.handlerWG.Done()
	defer p.activeHandlers.Add(-1)
	defer client.Close()

	t0 := time.Now()
	ctx := context.Background()

	lease, err := p.manager.Acquire(ctx, p.agentID, p.targetHost, p.targetPort)
	if err != nil {
		writeFrame(client, fmt.Sprintf("ERR %s %s", connectlimit.ErrorCode(err), err.Error()))
		return
	}

	// Lifecycle abort channel captured with the lease (same select added to
	// the real handlers); closed when this scope is torn down.
	abortCh := lease.Abort()

	dialCtx, dialCancel := context.WithCancel(ctx)
	defer dialCancel()

	type dialResult struct {
		c   net.Conn
		err error
	}
	dch := make(chan dialResult, 1)
	go func() {
		c, derr := p.dial(dialCtx, p.targetHost, p.targetPort)
		dch <- dialResult{c, derr}
	}()

	var targetConn net.Conn
	select {
	case dr := <-dch:
		targetConn = dr.c
		err = dr.err
	case <-abortCh:
		// Teardown (agent disconnect / forward delete / shutdown) fired:
		// release the establishment lease and let dialCtx cancel the dial.
		lease.Release()
		writeFrame(client, "ERR connect_aborted lifecycle_scope_closed")
		return
	case <-dialCtx.Done():
		lease.Release()
		return
	}

	// Establishment phase is complete (dial returned): release the slot
	// NOW — the long-lived data plane must not occupy a connect slot.
	lease.Release()

	if err != nil {
		writeFrame(client, "ERR agent_dial_failed "+err.Error())
		return
	}
	defer targetConn.Close()

	// Bidirectional bridge with first-byte instrumentation on target->client.
	fw := &firstByteWriter{w: client, t0: t0, rec: p.firstByte}
	bridgeDone := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(targetConn, client)
		if tc, ok := targetConn.(*net.TCPConn); ok {
			_ = tc.CloseWrite()
		}
		bridgeDone <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(fw, targetConn)
		bridgeDone <- struct{}{}
	}()
	<-bridgeDone
}

func writeFrame(c net.Conn, line string) {
	_ = c.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, _ = c.Write([]byte(line + "\n"))
	_ = c.SetWriteDeadline(time.Time{})
}

// ---- client helper ----

type clientReply struct {
	line    string
	latency time.Duration
	dialErr error
	readErr error
}

// pingClient opens a fresh connection to the proxy, sends PING <seq> and
// reads one newline-framed reply (PONG or ERR).
func pingClient(proxyAddr string, seq int, deadline time.Duration) clientReply {
	c, err := net.DialTimeout("tcp", proxyAddr, 3*time.Second)
	if err != nil {
		return clientReply{dialErr: err}
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(deadline))
	t0 := time.Now()
	if _, err := fmt.Fprintf(c, "PING %d\n", seq); err != nil {
		return clientReply{latency: time.Since(t0), readErr: err}
	}
	line, err := bufio.NewReader(c).ReadString('\n')
	return clientReply{
		line:    trimLine(line),
		latency: time.Since(t0),
		readErr: err,
	}
}

func trimLine(s string) string {
	for len(s) > 0 && (s[len(s)-1] == '\n' || s[len(s)-1] == '\r') {
		s = s[:len(s)-1]
	}
	return s
}

// waitFor polls a condition until it holds or the timeout elapses.
func waitFor(timeout, interval time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(interval)
	}
	return fn()
}
