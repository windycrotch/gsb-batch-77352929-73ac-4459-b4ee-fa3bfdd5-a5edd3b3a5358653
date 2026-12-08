// Package verify contains self-contained, dependency-free (beyond the
// repository's existing modules) verification harnesses for the Socket.IO
// presence and broadcast fixes.
//
// The tests in this package start the REAL zishang520 Socket.IO server and the
// REAL production adapter/gateway wiring; only the persistence and friend
// services are replaced by in-memory implementations with the same semantics
// as the PostgreSQL repositories. A tiny Socket.IO v4 / Engine.IO v4 client
// over gorilla/websocket acts as the load generator, so the probes run with
// `go test ./socket/...` without PostgreSQL, Redis, Node or Docker.
package verify

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// ClientConfig configures a minimal Socket.IO test client.
type ClientConfig struct {
	// BaseURL is the HTTP origin of the verification server, e.g.
	// http://127.0.0.1:19090.
	BaseURL string
	// Namespace is the Socket.IO namespace, e.g. "/chat".
	Namespace string
	// UID/Email are injected into the handshake query and turned into the
	// request context values by the verification server's auth wrapper,
	// mirroring the session middleware in production.
	UID   string
	Email string
	// OnEvent is invoked from the client read loop for every Socket.IO event.
	// Implementations must be safe for concurrent use where needed; the read
	// loop is single-goroutine per client.
	OnEvent func(eventName string, args []any)
}

// Client is a minimal Socket.IO v4 client speaking the same wire dialect as
// socket.io-client@4.x (Engine.IO protocol 4).
type Client struct {
	cfg ClientConfig

	ws      *websocket.Conn
	writeMu sync.Mutex

	ackSeq uint64

	acksMu sync.Mutex
	acks   map[uint64]chan []any

	nsReadyCh     chan struct{} // closed on the namespace CONNECT acknowledgement
	nsReadyOnce   sync.Once
	serverReadyCh chan struct{} // closed when the server finished registering listeners
	serverReadyOnce sync.Once

	closeOnce sync.Once
	closed    atomic.Bool
	errCh     chan error
}

// DialClient connects, performs the Engine.IO OPEN / Socket.IO CONNECT
// handshake for the configured namespace and returns once the namespace
// connection has been acknowledged.
func DialClient(cfg ClientConfig, handshakeTimeout time.Duration) (*Client, error) {
	return dialClientOnce(cfg, handshakeTimeout)
}

// DialClientRetry dials with retries. Under a heavily oversubscribed CI/shared
// host a small fraction of handshakes can miss their scheduling window even
// though the server is healthy; retrying the whole connection makes the
// verification probes repeatable without weakening any delivery invariant
// (each attempt is a fresh Socket.IO connection).
func DialClientRetry(cfg ClientConfig, handshakeTimeout time.Duration, attempts int) (*Client, error) {
	if attempts <= 0 {
		attempts = 3
	}
	if handshakeTimeout <= 0 {
		handshakeTimeout = 20 * time.Second
	}
	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		c, err := dialClientOnce(cfg, handshakeTimeout)
		if err == nil {
			return c, nil
		}
		lastErr = err
		if attempt < attempts {
			time.Sleep(time.Duration(attempt*250) * time.Millisecond)
		}
	}
	return nil, fmt.Errorf("dial %s/%s failed after %d attempts: %w", cfg.UID, cfg.Email, attempts, lastErr)
}

func dialClientOnce(cfg ClientConfig, handshakeTimeout time.Duration) (*Client, error) {
	if cfg.Namespace == "" {
		cfg.Namespace = "/chat"
	}
	if handshakeTimeout <= 0 {
		handshakeTimeout = 10 * time.Second
	}

	q := url.Values{}
	q.Set("EIO", "4")
	q.Set("transport", "websocket")
	if cfg.UID != "" {
		q.Set("uid", cfg.UID)
	}
	if cfg.Email != "" {
		q.Set("email", cfg.Email)
	}
	wsURL := stringsReplace(cfg.BaseURL, "http://", "ws://")
	wsURL = stringsReplace(wsURL, "https://", "wss://")
	wsURL = fmt.Sprintf("%s/socket.io/?%s", wsURL, q.Encode())

	dialer := websocket.Dialer{HandshakeTimeout: handshakeTimeout}
	header := http.Header{}
	header.Set("Origin", cfg.BaseURL)
	ws, _, err := dialer.Dial(wsURL, header)
	if err != nil {
		return nil, fmt.Errorf("dial socket.io %s: %w", wsURL, err)
	}

	c := &Client{
		cfg:           cfg,
		ws:            ws,
		acks:          make(map[uint64]chan []any),
		nsReadyCh:     make(chan struct{}),
		serverReadyCh: make(chan struct{}),
		errCh:         make(chan error, 16),
	}

	go c.readLoop()

	// Phase 1: namespace CONNECT acknowledgement.
	select {
	case <-c.nsReadyCh:
	case err := <-c.errCh:
		_ = c.Close()
		return nil, err
	case <-time.After(handshakeTimeout):
		_ = c.Close()
		return nil, fmt.Errorf("socket.io namespace connect timeout for %s", cfg.Email)
	}

	// Phase 2: the server's connection callback has registered all per-socket
	// listeners (joinRoom included) and emitted server_ready. Waiting here
	// removes the join-after-connect registration race.
	select {
	case <-c.serverReadyCh:
		return c, nil
	case err := <-c.errCh:
		_ = c.Close()
		return nil, err
	case <-time.After(handshakeTimeout):
		_ = c.Close()
		return nil, fmt.Errorf("server_ready timeout for %s", cfg.Email)
	}
}

func stringsReplace(s, old, new string) string {
	out := ""
	for {
		i := indexOf(s, old)
		if i < 0 {
			out += s
			break
		}
		out += s[:i] + new
		s = s[i+len(old):]
	}
	return out
}

func indexOf(s, sub string) int {
	for i := 0; i+len(sub) <= len(s); i++ {
		if s[i:i+len(sub)] == sub {
			return i
		}
	}
	return -1
}

// readLoop decodes Engine.IO and Socket.IO frames.
func (c *Client) readLoop() {
	defer func() {
		c.closed.Store(true)
		_ = c.ws.Close()
	}()

	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			if !c.closed.Load() {
				select {
				case c.errCh <- fmt.Errorf("read: %w", err):
				default:
				}
			}
			return
		}
		c.handleFrame(string(data))
	}
}

func (c *Client) handleFrame(frame string) {
	if len(frame) == 0 {
		return
	}
	engineType := frame[0]
	switch engineType {
	case '0': // Engine OPEN
		// Server advertise pingInterval/pingTimeout; nothing required beyond
		// the Socket.IO CONNECT we send next.
		_ = c.sendRaw("40" + c.nspPrefix())
	case '2': // Engine PING -> PONG
		_ = c.sendRaw("3")
	case '4': // Engine MESSAGE
		c.handleSocketPacket(frame[1:])
	case '6': // Engine NOOP
		return
	case '1': // Engine CLOSE
		return
	default:
		return
	}
}

// nspPrefix returns the "/chat," namespace prefix for non-default namespaces.
func (c *Client) nspPrefix() string {
	if c.cfg.Namespace != "" && c.cfg.Namespace != "/" {
		return c.cfg.Namespace + ","
	}
	return ""
}

// handleSocketPacket parses a Socket.IO packet string (without the Engine '4').
func (c *Client) handleSocketPacket(pkt string) {
	if len(pkt) == 0 {
		return
	}
	sioType := pkt[0]
	rest := pkt[1:]

	// Namespace prefix, if present (ends with ',').
	if len(rest) > 0 && rest[0] == '/' {
		comma := indexOfByte(rest, ',')
		if comma >= 0 {
			rest = rest[comma+1:]
		}
	}

	// Optional acknowledgement id (digits) immediately before the JSON payload.
	var ackID uint64
	hasAck := false
	i := 0
	for i < len(rest) && rest[i] >= '0' && rest[i] <= '9' {
		ackID = ackID*10 + uint64(rest[i]-'0')
		hasAck = true
		i++
	}
	jsonPart := rest[i:]

	switch sioType {
	case '0': // Socket CONNECT
		c.nsReadyOnce.Do(func() { close(c.nsReadyCh) })
	case '1': // Socket DISCONNECT
		return
	case '2': // EVENT
		var arr []any
		if jsonPart != "" {
			if err := json.Unmarshal([]byte(jsonPart), &arr); err != nil {
				return
			}
		}
		if len(arr) >= 1 {
			name, _ := arr[0].(string)
			args := arr[1:]
			if name == "server_ready" {
				c.serverReadyOnce.Do(func() { close(c.serverReadyCh) })
			}
			if c.cfg.OnEvent != nil {
				c.cfg.OnEvent(name, args)
			}
		}
	case '3': // ACK
		if !hasAck {
			return
		}
		var arr []any
		if jsonPart != "" {
			_ = json.Unmarshal([]byte(jsonPart), &arr)
		}
		c.acksMu.Lock()
		ch := c.acks[ackID]
		delete(c.acks, ackID)
		c.acksMu.Unlock()
		if ch != nil {
			select {
			case ch <- arr:
			default:
			}
		}
	case '4': // CONNECT_ERROR
		c.nsReadyOnce.Do(func() {
			select {
			case c.errCh <- fmt.Errorf("namespace connect error: %s", jsonPart):
			default:
			}
			close(c.nsReadyCh)
		})
	}
}

func indexOfByte(s string, b byte) int {
	for i := 0; i < len(s); i++ {
		if s[i] == b {
			return i
		}
	}
	return -1
}

func (c *Client) sendRaw(frame string) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.ws.WriteMessage(websocket.TextMessage, []byte(frame))
}

// Emit sends a Socket.IO event without an acknowledgement. payload is the
// single data argument (the server handler receives it as args[0]).
func (c *Client) Emit(eventName string, payload any) error {
	arr := []any{eventName, payload}
	body, err := json.Marshal(arr)
	if err != nil {
		return err
	}
	return c.sendRaw("42" + c.nspPrefix() + string(body))
}

// EmitAck sends an event and waits for the server acknowledgement. The returned
// slice is the decoded ACK argument array (for this server that is typically a
// single map like {"status":"success","message":"<message_id>"}).
func (c *Client) EmitAck(eventName string, payload any, timeout time.Duration) ([]any, error) {
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	id := atomic.AddUint64(&c.ackSeq, 1)
	ch := make(chan []any, 1)

	c.acksMu.Lock()
	c.acks[id] = ch
	c.acksMu.Unlock()

	arr := []any{eventName, payload}
	body, err := json.Marshal(arr)
	if err != nil {
		c.acksMu.Lock()
		delete(c.acks, id)
		c.acksMu.Unlock()
		return nil, err
	}
	frame := fmt.Sprintf("42%s%d%s", c.nspPrefix(), id, string(body))
	if err := c.sendRaw(frame); err != nil {
		c.acksMu.Lock()
		delete(c.acks, id)
		c.acksMu.Unlock()
		return nil, err
	}

	select {
	case ack := <-ch:
		return ack, nil
	case <-time.After(timeout):
		c.acksMu.Lock()
		delete(c.acks, id)
		c.acksMu.Unlock()
		return nil, fmt.Errorf("ack timeout for %s", eventName)
	}
}

// Close gracefully closes the WebSocket, which triggers the server's disconnect
// handler promptly.
func (c *Client) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		_ = c.ws.WriteControl(websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""),
			time.Now().Add(2*time.Second))
		err = c.ws.Close()
	})
	return err
}

// ForceClose drops the underlying connection without a graceful close frame,
// simulating an abrupt network disconnect at the transport level.
func (c *Client) ForceClose() error {
	c.closed.Store(true)
	return c.ws.Close()
}

// Closed reports whether the client connection has been closed locally or by
// the read loop after a peer error/close.
func (c *Client) Closed() bool { return c.closed.Load() }
