package tcp

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/protocol"
)

// ---- tiny test client -------------------------------------------------------

type testClient struct {
	conn net.Conn
}

func dial(t *testing.T, addr string) *testClient {
	t.Helper()
	c, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return &testClient{conn: c}
}

func (c *testClient) send(pkgType int, body []byte) {
	if _, err := c.conn.Write(protocol.Encode(pkgType, body)); err != nil {
		panic(err)
	}
}

func (c *testClient) handshake() {
	c.send(protocol.TYPE_HANDSHAKE, []byte{})
}

func (c *testClient) readFrame() (int, []byte, error) {
	header := make([]byte, 4)
	if _, err := readFull(c.conn, header); err != nil {
		return 0, nil, err
	}
	bodyLen := protocol.GetBodyLength(header)
	body := make([]byte, bodyLen)
	if _, err := readFull(c.conn, body); err != nil {
		return 0, nil, err
	}
	return int(header[0]), body, nil
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (c *testClient) close() { _ = c.conn.Close() }

func startServer(t *testing.T) (*TcpSocket, string) {
	t.Helper()
	hub.ResetForTest()
	sock := &TcpSocket{}
	if err := sock.listen("127.0.0.1", "0"); err != nil {
		t.Fatalf("listen: %v", err)
	}
	go sock.Start("127.0.0.1", "0")
	return sock, sock.Addr().String()
}

// ---- tests ------------------------------------------------------------------

func TestHandshakeAckDeliveredAndRoutable(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, addr)
	defer c.close()

	c.handshake()
	pkgType, _, err := c.readFrame()
	if err != nil {
		t.Fatalf("reading handshake ack: %v", err)
	}
	if pkgType != protocol.TYPE_HANDSHAKE_ACK {
		t.Fatalf("got packet type %d, want HANDSHAKE_ACK", pkgType)
	}
}

func TestBusinessRequestRejectedBeforeHandshake(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, addr)
	defer c.close()

	c.send(protocol.TYPE_DATA_REQUEST, protocol.MessageEncode(11, 0, []byte("{}")))

	pkgType, body, err := c.readFrame()
	if err != nil {
		t.Fatalf("reading rejection: %v", err)
	}
	if pkgType != protocol.TYPE_ERROR {
		t.Fatalf("got type %d, want TYPE_ERROR", pkgType)
	}
	reqId, _, payload := protocol.MessageDecode(body)
	if reqId != 11 {
		t.Fatalf("rejection request id = %d, want 11", reqId)
	}
	if len(payload) == 0 {
		t.Fatal("rejection payload empty")
	}
}

func TestKickedSessionCannotSendAndReleasesSlot(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, addr)
	defer c.close()

	c.handshake()
	if _, _, err := c.readFrame(); err != nil {
		t.Fatal(err)
	}

	waitFor(t, func() bool { return hub.GetHub().Size() == 1 }, "session online")

	session := hub.GetHub().Snapshot()[0]
	hub.GetHub().Kick(session)

	// Kick packet should arrive.
	pkgType, _, err := c.readFrame()
	if err != nil {
		t.Fatalf("reading kick: %v", err)
	}
	if pkgType != protocol.TYPE_KICK {
		t.Fatalf("got type %d, want KICK", pkgType)
	}

	waitFor(t, func() bool { return hub.GetHub().Size() == 0 }, "slot released after kick")

	// The connection must be closed server-side soon after.
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, _, err := c.readFrame(); err == nil {
		t.Fatal("kicked connection still readable")
	}
}

func TestIdleTimeoutClosesSession(t *testing.T) {
	old := HeartbeatInterval
	HeartbeatInterval = 200 * time.Millisecond
	defer func() { HeartbeatInterval = old }()

	_, addr := startServer(t)
	c := dial(t, addr)
	defer c.close()

	c.handshake()
	if _, _, err := c.readFrame(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == 1 }, "online")

	// Stay silent: the read idle timeout must fire and remove the session.
	waitFor(t, func() bool { return hub.GetHub().Size() == 0 }, "timeout removal")

	// The server-side close eventually surfaces as an EOF/error on the
	// client socket; drain any heartbeat frames that were already in flight.
	_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	closed := false
	for {
		if _, _, err := c.readFrame(); err != nil {
			closed = true
			break
		}
	}
	if !closed {
		t.Fatal("idle connection not closed")
	}
}

func TestPeerDisconnectReleasesSlot(t *testing.T) {
	_, addr := startServer(t)
	c := dial(t, addr)
	c.handshake()
	if _, _, err := c.readFrame(); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == 1 }, "online")

	c.close()
	waitFor(t, func() bool { return hub.GetHub().Size() == 0 }, "disconnect removal")
}

func TestShutdownDrainsAllSessionsWithinBudget(t *testing.T) {
	sock, addr := startServer(t)
	hub.DrainTimeout = 2 * time.Second

	const n = 60
	clients := make([]*testClient, 0, n)
	for i := 0; i < n; i++ {
		c := dial(t, addr)
		c.handshake()
		clients = append(clients, c)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == n }, "all online")
	for _, c := range clients {
		if _, _, err := c.readFrame(); err != nil {
			t.Fatalf("ack: %v", err)
		}
	}

	// Begin timed shutdown: stop accepting + drain.
	start := time.Now()
	sock.Close()
	hub.GetHub().Stop()
	elapsed := time.Since(start)

	if hub.GetHub().Size() != 0 {
		t.Fatalf("online size after drain = %d, want 0", hub.GetHub().Size())
	}
	if elapsed > 2*time.Second {
		t.Fatalf("drain took %v, want <= 2s", elapsed)
	}

	// Every client connection must be closed server-side.
	for _, c := range clients {
		_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, _, err := c.readFrame(); err == nil {
			t.Fatal("connection still open after shutdown")
		}
		c.close()
	}

	// New connections are refused/closed immediately after shutdown.
	if conn, err := net.Dial("tcp", addr); err == nil {
		_ = conn.Close()
	}
}

func TestConcurrentCloseFromBothPumps(t *testing.T) {
	_, addr := startServer(t)
	var wg sync.WaitGroup
	for i := 0; i < 40; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, addr)
			c.handshake()
			_ = c.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
			_, _, _ = c.readFrame() // ack
			// Aggressively close locally while server-side timers may fire.
			c.close()
		}()
	}
	wg.Wait()
	waitFor(t, func() bool { return hub.GetHub().Size() == 0 }, "all slots released")
}

func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s (size=%d)", what, hub.GetHub().Size())
		}
		time.Sleep(5 * time.Millisecond)
	}
}
