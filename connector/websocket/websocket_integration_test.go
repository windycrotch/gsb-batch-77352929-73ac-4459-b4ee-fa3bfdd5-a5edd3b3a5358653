package websocket

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	gws "github.com/gorilla/websocket"
	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/protocol"
)

func startWSServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	hub.ResetForTest()

	up := gws.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		session := hub.NewSession(hub.UniqueId(), conn)
		if session == nil {
			_ = conn.Close()
			return
		}
		go readPump(session)
		go writePump(session)
	})
	ts := httptest.NewServer(handler)
	url := "ws" + strings.TrimPrefix(ts.URL, "http")
	return ts, url
}

func wsDial(t *testing.T, url string) *gws.Conn {
	t.Helper()
	c, _, err := gws.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("ws dial: %v", err)
	}
	return c
}

func readWSFrame(t *testing.T, c *gws.Conn) (int, []byte) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := c.ReadMessage()
	if err != nil {
		t.Fatalf("read ws frame: %v", err)
	}
	pkgType, body := protocol.Decode(data)
	return pkgType, body
}

func TestWSHandshakeAndRejection(t *testing.T) {
	ts, url := startWSServer(t)
	defer ts.Close()
	c := wsDial(t, url)
	defer c.Close()

	// Business request before handshake -> TYPE_ERROR.
	_ = c.WriteMessage(gws.BinaryMessage,
		protocol.Encode(protocol.TYPE_DATA_REQUEST, protocol.MessageEncode(3, 0, []byte("{}"))))
	pkgType, body := readWSFrame(t, c)
	if pkgType != protocol.TYPE_ERROR {
		t.Fatalf("got type %d, want TYPE_ERROR", pkgType)
	}
	if reqId, _, _ := protocol.MessageDecode(body); reqId != 3 {
		t.Fatalf("rejection request id = %d, want 3", reqId)
	}

	// Proper handshake -> ack.
	_ = c.WriteMessage(gws.BinaryMessage, protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	if pkgType, _ = readWSFrame(t, c); pkgType != protocol.TYPE_HANDSHAKE_ACK {
		t.Fatalf("got type %d, want HANDSHAKE_ACK", pkgType)
	}
}

func TestWSKickReleasesSlot(t *testing.T) {
	ts, url := startWSServer(t)
	defer ts.Close()
	c := wsDial(t, url)
	defer c.Close()

	_ = c.WriteMessage(gws.BinaryMessage, protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	if pt, _ := readWSFrame(t, c); pt != protocol.TYPE_HANDSHAKE_ACK {
		t.Fatalf("want ack, got %d", pt)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == 1 }, "online")

	hub.GetHub().Kick(hub.GetHub().Snapshot()[0])
	if pt, _ := readWSFrame(t, c); pt != protocol.TYPE_KICK {
		t.Fatalf("want kick, got %d", pt)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == 0 }, "slot released")
}

func TestWSShutdownDrains(t *testing.T) {
	ts, url := startWSServer(t)
	defer ts.Close()

	const n = 30
	conns := make([]*gws.Conn, 0, n)
	for i := 0; i < n; i++ {
		c := wsDial(t, url)
		_ = c.WriteMessage(gws.BinaryMessage, protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
		conns = append(conns, c)
	}
	waitFor(t, func() bool { return hub.GetHub().Size() == n }, "all online")
	for _, c := range conns {
		if pt, _ := readWSFrame(t, c); pt != protocol.TYPE_HANDSHAKE_ACK {
			t.Fatalf("want ack, got %d", pt)
		}
	}

	start := time.Now()
	hub.GetHub().Stop()
	if hub.GetHub().Size() != 0 {
		t.Fatalf("size after drain = %d, want 0", hub.GetHub().Size())
	}
	if time.Since(start) > 2*time.Second {
		t.Fatal("drain exceeded 2s")
	}

	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Add(1)
		go func(c *gws.Conn) {
			defer wg.Done()
			_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
			for {
				if _, _, err := c.ReadMessage(); err != nil {
					return
				}
			}
		}(c)
	}
	wg.Wait()
	for _, c := range conns {
		_ = c.Close()
	}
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
