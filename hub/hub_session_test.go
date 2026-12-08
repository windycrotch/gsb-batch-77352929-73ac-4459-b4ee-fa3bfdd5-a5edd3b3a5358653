package hub

import (
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/pengzj/swift/protocol"
)

// fakeConn is an in-memory Connection that records closes without touching
// the network.
type fakeConn struct {
	mu     sync.Mutex
	closed int
}

func (c *fakeConn) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed++
	return nil
}

func (c *fakeConn) closeCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

func newTestSession() (*Session, *fakeConn) {
	c := &fakeConn{}
	s := NewSession(UniqueId(), c)
	return s, c
}

func TestSessionStartsInNewState(t *testing.T) {
	s, _ := newTestSession()
	defer s.Close()
	if s.State() != StateNew {
		t.Fatalf("new session state = %d, want StateNew", s.State())
	}
}

func TestHandshakeRequiredBeforeBusiness(t *testing.T) {
	s, _ := newTestSession()
	defer s.Close()

	// A business request before the handshake must be rejected with an
	// identifiable TYPE_ERROR carrying CodeNoHandshake.
	req := protocol.Encode(
		protocol.TYPE_DATA_REQUEST,
		protocol.MessageEncode(7, 0, []byte("{}")),
	)
	s.HandleData(req)

	select {
	case out := <-s.Send:
		pkgType, body := protocol.Decode(out)
		if pkgType != protocol.TYPE_ERROR {
			t.Fatalf("rejection packet type = %d, want TYPE_ERROR(%d)", pkgType, protocol.TYPE_ERROR)
		}
		reqId, _, payload := protocol.MessageDecode(body)
		if reqId != 7 {
			t.Fatalf("error response request id = %d, want 7", reqId)
		}
		var eb ErrorBody
		if err := json.Unmarshal(payload, &eb); err != nil {
			t.Fatalf("error body is not json: %v", err)
		}
		if eb.Code != CodeNoHandshake {
			t.Fatalf("error code = %d, want %d", eb.Code, CodeNoHandshake)
		}
	case <-time.After(time.Second):
		t.Fatal("no rejection response for un-handshaked request")
	}

	// Complete the handshake; an ack must be queued.
	s.HandleData(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	if s.State() != StateHandshaked {
		t.Fatalf("state after handshake = %d, want StateHandshaked", s.State())
	}
	ack := <-s.Send
	if pt, _ := protocol.Decode(ack); pt != protocol.TYPE_HANDSHAKE_ACK {
		t.Fatalf("handshake response type = %d, want ACK", pt)
	}
}

func TestHandshakeAckNotLostAndIdempotent(t *testing.T) {
	s, _ := newTestSession()
	defer s.Close()

	// Replayed handshakes must each get an ack but state transitions once.
	for i := 0; i < 3; i++ {
		s.HandleData(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
		select {
		case out := <-s.Send:
			if pt, _ := protocol.Decode(out); pt != protocol.TYPE_HANDSHAKE_ACK {
				t.Fatalf("handshake %d got packet type %d", i, pt)
			}
		case <-time.After(time.Second):
			t.Fatalf("handshake ack %d lost", i)
		}
	}
	if s.State() != StateHandshaked {
		t.Fatalf("state = %d, want StateHandshaked", s.State())
	}
}

func TestCloseIsIdempotentAndStopsWrites(t *testing.T) {
	s, c := newTestSession()

	var wg sync.WaitGroup
	// Close from many goroutines simultaneously, mimicking read pump, write
	// pump and shutdown racing each other.
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); s.Close() }()
	}
	wg.Wait()

	if s.State() != StateClosed {
		t.Fatalf("state = %d, want StateClosed", s.State())
	}
	if c.closeCount() != 1 {
		t.Fatalf("underlying conn closed %d times, want exactly 1", c.closeCount())
	}

	// No write after close may block or panic; the channel must stay open
	// (closing it is precisely what would create send-on-closed panics).
	if err := s.Write([]byte{1, 2, 3}); err != ErrSessionClosed {
		t.Fatalf("write after close err = %v, want ErrSessionClosed", err)
	}
}

func TestKickedSessionRejectsTrafficAndClosesOnce(t *testing.T) {
	oldDelay := KickCloseDelay
	KickCloseDelay = 20 * time.Millisecond
	defer func() { KickCloseDelay = oldDelay }()

	s, c := newTestSession()
	s.HandleData(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	<-s.Send // drain ack

	s.Kick([]byte("bye"))

	// Kick packet is queued.
	kickPkt := <-s.Send
	if pt, _ := protocol.Decode(kickPkt); pt != protocol.TYPE_KICK {
		t.Fatalf("expected TYPE_KICK, got %d", pt)
	}

	// Traffic is rejected immediately, before the delayed close fires.
	req := protocol.Encode(protocol.TYPE_DATA_REQUEST,
		protocol.MessageEncode(1, 0, []byte("{}")))
	s.HandleData(req)
	select {
	case out := <-s.Send:
		if pt, _ := protocol.Decode(out); pt != protocol.TYPE_ERROR {
			t.Fatalf("kicked session request not rejected: type %d", pt)
		}
	case <-time.After(time.Second):
		t.Fatal("kicked session request produced no rejection")
	}

	// Session closes exactly once after the kick delay.
	deadline := time.After(2 * time.Second)
	for s.State() != StateClosed {
		select {
		case <-deadline:
			t.Fatal("kicked session never closed")
		case <-time.After(5 * time.Millisecond):
		}
	}
	time.Sleep(50 * time.Millisecond)
	if c.closeCount() != 1 {
		t.Fatalf("conn closed %d times after kick, want 1", c.closeCount())
	}
}

func TestHandleDataOnClosedSessionIsNoop(t *testing.T) {
	s, _ := newTestSession()
	s.Close()
	before := len(s.Send)
	s.HandleData(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	if len(s.Send) != before {
		t.Fatal("closed session produced output")
	}
}

func TestHubOnlineCountMatchesSessions(t *testing.T) {
	h := NewHub()
	sessions := make([]*Session, 0, 50)
	conns := make([]*fakeConn, 0, 50)
	for i := 0; i < 50; i++ {
		c := &fakeConn{}
		s := &Session{
			Id:         UniqueId(),
			Conn:       c,
			Send:       make(chan []byte, SendBufferSize),
			hub:        h,
			state:      StateNew,
			done:       make(chan struct{}),
			handlerMap: map[string]func(){},
			userData:   map[string]interface{}{},
		}
		if !h.add(s) {
			t.Fatal("add rejected a session on a fresh hub")
		}
		sessions = append(sessions, s)
		conns = append(conns, c)
	}
	if h.Size() != 50 {
		t.Fatalf("size = %d, want 50", h.Size())
	}

	// Removing half, some twice to prove idempotency.
	for i := 0; i < 25; i++ {
		h.remove(sessions[i])
		h.remove(sessions[i])
	}
	if h.Size() != 25 {
		t.Fatalf("size after removals = %d, want 25", h.Size())
	}

	h.StopWithTimeout(time.Second)

	// The drain closes every session (closing the fake conn exactly once);
	// release the local-hub slots the way each connector's close path does
	// through hub.remove.
	for _, s := range sessions[25:] {
		h.remove(s)
	}
	if h.Size() != 0 {
		t.Fatalf("size after stop = %d, want 0", h.Size())
	}
	if !h.IsStopped() {
		t.Fatal("hub should report stopped after Stop")
	}
	// Every remaining session was closed exactly once by the drain.
	for i := 25; i < 50; i++ {
		if conns[i].closeCount() != 1 {
			t.Fatalf("session %d conn closed %d times, want 1", i, conns[i].closeCount())
		}
	}
}

func TestHubRejectsRegistrationAfterStop(t *testing.T) {
	h := NewHub()
	h.StopWithTimeout(100 * time.Millisecond)

	c := &fakeConn{}
	s := &Session{
		Id:         UniqueId(),
		Conn:       c,
		Send:       make(chan []byte),
		hub:        h,
		state:      StateNew,
		done:       make(chan struct{}),
		handlerMap: map[string]func(){},
		userData:   map[string]interface{}{},
	}
	if h.add(s) {
		t.Fatal("hub accepted a session after shutdown")
	}
}

func TestConcurrentSessionLifecycleNoPanic(t *testing.T) {
	// Hammer add/remove/close/size concurrently; any double-close or map
	// race surfaces under -race.
	h := NewHub()
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := &fakeConn{}
			s := &Session{
				Id:         UniqueId(),
				Conn:       c,
				Send:       make(chan []byte, SendBufferSize),
				hub:        h,
				state:      StateNew,
				done:       make(chan struct{}),
				handlerMap: map[string]func(){},
				userData:   map[string]interface{}{},
			}
			if !h.add(s) {
				return
			}
			go s.Close()
			s.Close()
			h.remove(s)
			_ = h.Size()
		}()
	}
	wg.Wait()
	if h.Size() != 0 {
		t.Fatalf("size = %d, want 0", h.Size())
	}
}
