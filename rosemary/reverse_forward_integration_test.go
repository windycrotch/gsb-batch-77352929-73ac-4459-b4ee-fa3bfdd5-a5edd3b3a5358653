package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"io"
	"net"
	"sync"
	"testing"
	"time"
)

// This file integration-tests the REAL production handler
// handleReverseForwardConn (the server-side reverse-forward path wired into
// the connect-limit manager) without QUIC or a real agent: a net.Pipe pair
// stands in for the encrypted bind-agent control connection, and the test
// plays the agent side (answer connect, echo data, or go silent).

func initIntegrationKey(t *testing.T) {
	t.Helper()
	setEncryptionKey(bytes.Repeat([]byte{0x77}, 32))
}

// fakeBindAgent registers a fake bind-mode agent control connection backed
// by a net.Pipe. The server side of the pipe is stored in bindConns exactly
// like handleBindAgentConn would; the test holds the agent side.
type fakeBindAgent struct {
	agentID   string
	connID    string
	serverEnd net.Conn
	agentEnd  net.Conn
	writeMu   sync.Mutex
}

func newFakeBindAgent(t *testing.T, agentID string) *fakeBindAgent {
	t.Helper()
	agentEnd, serverEnd := net.Pipe()
	fa := &fakeBindAgent{
		agentID:   agentID,
		connID:    "test-bind-" + agentID,
		serverEnd: serverEnd,
		agentEnd:  agentEnd,
	}
	connLock.Lock()
	connections[agentID] = &AgentInfo{ID: agentID, DirectWSConnID: fa.connID}
	bindConns[fa.connID] = serverEnd
	bindWriteMus[fa.connID] = &sync.Mutex{}
	connLock.Unlock()
	t.Cleanup(func() {
		connLock.Lock()
		delete(connections, agentID)
		delete(bindConns, fa.connID)
		delete(bindWriteMus, fa.connID)
		connLock.Unlock()
		_ = agentEnd.Close()
		_ = serverEnd.Close()
	})
	return fa
}

// readFrame reads one length-prefixed encrypted frame and returns the
// decrypted JSON Message bytes.
func (f *fakeBindAgent) readFrame(t *testing.T) []byte {
	t.Helper()
	_ = f.agentEnd.SetReadDeadline(time.Now().Add(5 * time.Second))
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(f.agentEnd, hdr); err != nil {
		t.Fatalf("fake agent: read frame header: %v", err)
	}
	n := binary.BigEndian.Uint32(hdr)
	if n == 0 || n > 4<<20 {
		t.Fatalf("fake agent: bad frame length %d", n)
	}
	enc := make([]byte, n)
	if _, err := io.ReadFull(f.agentEnd, enc); err != nil {
		t.Fatalf("fake agent: read frame payload: %v", err)
	}
	plain, err := decrypt(enc, getEncryptionKey())
	if err != nil {
		t.Fatalf("fake agent: decrypt: %v", err)
	}
	return plain
}

// writeMessage frames and encrypts a Message to the server.
func (f *fakeBindAgent) writeMessage(t *testing.T, msg Message) {
	t.Helper()
	payload, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	enc, err := encrypt(payload, getEncryptionKey())
	if err != nil {
		t.Fatal(err)
	}
	hdr := make([]byte, 4)
	binary.BigEndian.PutUint32(hdr, uint32(len(enc)))
	f.writeMu.Lock()
	defer f.writeMu.Unlock()
	_ = f.agentEnd.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := f.agentEnd.Write(append(hdr, enc...)); err != nil {
		t.Fatalf("fake agent: write frame: %v", err)
	}
}

// readConnectRequest reads the next frame and decodes the ConnectRequest.
func (f *fakeBindAgent) readConnectRequest(t *testing.T) ConnectRequest {
	t.Helper()
	var msg Message
	if err := json.Unmarshal(f.readFrame(t), &msg); err != nil {
		t.Fatalf("decode message: %v", err)
	}
	var req ConnectRequest
	if err := json.Unmarshal(msg.Payload, &req); err != nil {
		t.Fatalf("decode connect request: %v", err)
	}
	return req
}

// drainOneFrame reads and discards one frame (used to consume the handler's
// final close data frame so its control write does not block on the pipe).
func (f *fakeBindAgent) drainOneFrame() error {
	_ = f.agentEnd.SetReadDeadline(time.Now().Add(3 * time.Second))
	hdr := make([]byte, 4)
	if _, err := io.ReadFull(f.agentEnd, hdr); err != nil {
		return err
	}
	n := binary.BigEndian.Uint32(hdr)
	if n == 0 || n > 4<<20 {
		return nil
	}
	_, err := io.CopyN(io.Discard, f.agentEnd, int64(n))
	return err
}

func waitHandlerDone(done <-chan struct{}, t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(timeout):
		t.Fatalf("handler did not exit within %v", timeout)
	}
}

// TestReverseForwardHandlerEchoAndEarlySlotRelease drives the real handler
// end-to-end over pipes: connect handshake, early slot release while the
// tunnel is still up, and bidirectional byte relay through simulated agent
// data messages.
func TestReverseForwardHandlerEchoAndEarlySlotRelease(t *testing.T) {
	initIntegrationKey(t)
	const agentID = "it-rf-echo"
	fa := newFakeBindAgent(t, agentID)

	clientServer, clientTest := net.Pipe()
	done := make(chan struct{})
	go func() {
		handleReverseForwardConn(clientServer, agentID, "127.0.0.1", 19090, "test-listener-echo")
		close(done)
	}()

	req := fa.readConnectRequest(t)
	if req.TargetHost != "127.0.0.1" || req.TargetPort != 19090 {
		t.Fatalf("unexpected connect target %s:%d", req.TargetHost, req.TargetPort)
	}

	// Agent confirms the target dial succeeded.
	respPayload, _ := json.Marshal(ConnectResponse{ConnID: req.ConnID, Success: true})
	handleMsgConnectResp(Message{Type: "connect_response", Payload: respPayload})

	// Wait until the handler has registered the pending connection.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, ok := pendingConns.Load(req.ConnID); ok {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if _, ok := pendingConns.Load(req.ConnID); !ok {
		t.Fatal("pending connection not registered after connect response")
	}

	// The establishment slot must already be released even though the tunnel
	// is live — slots bound dials, not session lifetime. Releasing the last
	// lease also garbage-collects the empty scope, so an absent agent entry
	// counts as released (Active == 0).
	deadline = time.Now().Add(2 * time.Second)
	released := false
	for time.Now().Before(deadline) {
		snap := connectLimitManager.Snapshot()
		active := 0
		if a, ok := snap.Agents[agentID]; ok {
			active = a.Active
		}
		if active == 0 {
			released = true
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !released {
		t.Fatalf("slot not released at establishment completion: %+v", connectLimitManager.Snapshot().Agents[agentID])
	}

	// Client sends a payload; the handler relays it as a data frame to the
	// (fake) agent; the agent echoes it back via handleMsgData.
	_ = clientTest.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err := clientTest.Write([]byte("hello-through-forward\n")); err != nil {
		t.Fatalf("client write: %v", err)
	}
	dataFrame := fa.readFrame(t)
	var outerMsg Message
	if err := json.Unmarshal(dataFrame, &outerMsg); err != nil {
		t.Fatalf("decode outer message: %v", err)
	}
	var dataMsg DataMessage
	if err := json.Unmarshal(outerMsg.Payload, &dataMsg); err != nil {
		t.Fatalf("decode data message: %v", err)
	}
	if outerMsg.Type != "data" || dataMsg.ConnID != req.ConnID || string(dataMsg.Data) != "hello-through-forward\n" {
		t.Fatalf("relayed data mismatch: type=%s conn=%s data=%q close=%v", outerMsg.Type, dataMsg.ConnID, dataMsg.Data, dataMsg.Close)
	}
	// Simulate the target/agent returning the bytes through the server's
	// data-message dispatch path.
	echoPayload, _ := json.Marshal(DataMessage{ConnID: req.ConnID, Data: dataMsg.Data})
	handleMsgData(Message{Type: "data", Payload: echoPayload})

	_ = clientTest.SetReadDeadline(time.Now().Add(5 * time.Second))
	buf := make([]byte, 64)
	n, err := clientTest.Read(buf)
	if err != nil {
		t.Fatalf("client read echo: %v", err)
	}
	if string(buf[:n]) != "hello-through-forward\n" {
		t.Fatalf("client got %q", buf[:n])
	}

	// Close the client side; the handler sends a final close data frame to
	// the fake agent. Drain that frame so the handler's control write and
	// its deferred teardown complete promptly.
	_ = clientTest.Close()
	if err := fa.drainOneFrame(); err != nil {
		t.Fatalf("drain close frame: %v", err)
	}
	waitHandlerDone(done, t, 3*time.Second)

	snap := connectLimitManager.Snapshot()
	if snap.TotalActive != 0 {
		t.Fatalf("active leases remain after handler exit: %+v", snap)
	}
}

// TestReverseForwardHandlerAbortOnAgentReset verifies the edited select
// aborts the connect wait when releaseConnectSlotsForAgent runs (the
// cleanupAgentConn hook), closing the client connection within the SLA.
func TestReverseForwardHandlerAbortOnAgentReset(t *testing.T) {
	initIntegrationKey(t)
	const agentID = "it-rf-abort"
	fa := newFakeBindAgent(t, agentID)

	clientServer, clientTest := net.Pipe()
	done := make(chan struct{})
	go func() {
		handleReverseForwardConn(clientServer, agentID, "127.0.0.1", 19091, "test-listener-abort")
		close(done)
	}()

	req := fa.readConnectRequest(t) // handler is now waiting for a response
	_ = req

	start := time.Now()
	releaseConnectSlotsForAgent(agentID) // production disconnect hook
	elapsed := time.Since(start)
	if elapsed > connectConvergeBudget {
		t.Fatalf("ResetAgent took %v", elapsed)
	}

	waitHandlerDone(done, t, connectConvergeBudget+time.Second)

	// The client-facing conn must be closed by the handler defer.
	_ = clientTest.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := clientTest.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected client connection to be closed after agent reset")
	}
	_ = clientTest.Close()

	snap := connectLimitManager.Snapshot()
	if len(snap.Agents) != 0 || snap.TotalActive != 0 || snap.TotalWaiting != 0 {
		t.Fatalf("limiter not clean after abort: %+v", snap)
	}
}

// TestReverseForwardHandlerQueueTimeout exercises the real handler's
// acquire path against a saturated target: it must give up after ~3s and
// return (closing the client conn) instead of hanging forever.
func TestReverseForwardHandlerQueueTimeout(t *testing.T) {
	initIntegrationKey(t)
	const agentID = "it-rf-queue"
	const host, port = "127.0.0.1", 19092

	var holders []func()
	for i := 0; i < maxTargetConnectDials; i++ {
		rel, _, err := acquireConnectSlot(agentID, host, port)
		if err != nil {
			t.Fatalf("holder %d: %v", i, err)
		}
		holders = append(holders, rel)
	}
	defer func() {
		for _, rel := range holders {
			rel()
		}
	}()

	clientServer, clientTest := net.Pipe()
	done := make(chan struct{})
	start := time.Now()
	go func() {
		handleReverseForwardConn(clientServer, agentID, host, port, "test-listener-queue")
		close(done)
	}()

	select {
	case <-done:
		elapsed := time.Since(start)
		if elapsed < 2800*time.Millisecond || elapsed > 5*time.Second {
			t.Fatalf("handler queue wait = %v, want ~3s bounded timeout", elapsed)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("throttled handler hung past the 3s queue budget")
	}

	_ = clientTest.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := clientTest.Read(make([]byte, 1)); err == nil {
		t.Fatal("expected client conn closed after queue timeout")
	}
	_ = clientTest.Close()
}
