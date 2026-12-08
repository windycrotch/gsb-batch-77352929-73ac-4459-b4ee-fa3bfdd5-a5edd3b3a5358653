package websocket

import (
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/logger"
)

var (
	// HeartbeatInterval drives the server->client ping and the read deadline.
	// Exported so tests can shrink it.
	HeartbeatInterval = 10 * time.Second

	writeWait      = 5 * time.Second
	maxMessageSize = int64(16 * 1024 * 1024)
)

var upgrader = websocket.Upgrader{
	ReadBufferSize:  4096,
	WriteBufferSize: 4096,
}

// WebSocket listens for browser-style clients.
type WebSocket struct {
	server    *http.Server
	closeOnce sync.Once
}

func (socket *WebSocket) Start(host, port string) {
	upgrader.CheckOrigin = func(r *http.Request) bool { return true }

	mux := http.NewServeMux()
	mux.HandleFunc("/", socket.serveWs)
	socket.server = &http.Server{
		Addr:    net.JoinHostPort(host, port),
		Handler: mux,
	}

	if err := socket.server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		logger.Fatal(err)
	}
}

// Close stops accepting HTTP upgrades. In-flight sessions are drained
// separately by hub.Stop.
func (socket *WebSocket) Close() {
	socket.closeOnce.Do(func() {
		if socket.server != nil {
			_ = socket.server.Close()
		}
	})
}

func (socket *WebSocket) serveWs(w http.ResponseWriter, r *http.Request) {
	h := hub.GetHub()
	if h.IsStopped() {
		http.Error(w, "server is shutting down", http.StatusServiceUnavailable)
		return
	}

	conn, err := upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}

	if h.IsStopped() {
		_ = conn.Close()
		return
	}

	session := hub.NewSession(hub.UniqueId(), conn)
	if session == nil {
		_ = conn.Close()
		return
	}

	go readPump(session)
	go writePump(session)
}

func readPump(session *hub.Session) {
	defer session.Close()
	conn := session.Conn.(*websocket.Conn)

	idleTimeout := HeartbeatInterval + HeartbeatInterval/2
	conn.SetReadLimit(maxMessageSize)
	_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
	conn.SetPongHandler(func(string) error {
		return conn.SetReadDeadline(time.Now().Add(idleTimeout))
	})

	for {
		messageType, p, err := conn.ReadMessage()
		if err != nil {
			return
		}

		switch messageType {
		case websocket.BinaryMessage, websocket.TextMessage:
			session.HandleData(p)
		case websocket.PingMessage:
			_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
			err := conn.WriteControl(
				websocket.PongMessage, []byte{},
				time.Now().Add(writeWait),
			)
			if err != nil {
				return
			}
		case websocket.CloseMessage:
			return
		}
	}
}

func writePump(session *hub.Session) {
	defer session.Close()
	conn := session.Conn.(*websocket.Conn)

	ticker := time.NewTicker(HeartbeatInterval * 9 / 10)
	defer ticker.Stop()

	flush := func(payload []byte) bool {
		_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
		writer, err := conn.NextWriter(websocket.BinaryMessage)
		if err != nil {
			return false
		}
		if _, err := writer.Write(payload); err != nil {
			_ = writer.Close()
			return false
		}
		return writer.Close() == nil
	}

	for {
		select {
		case <-session.Done():
			return
		case message := <-session.Send:
			// Coalesce queued frames into one WebSocket message.
			payload := make([]byte, 0, len(message))
			payload = append(payload, message...)
			drained := len(session.Send)
			for i := 0; i < drained; i++ {
				select {
				case m := <-session.Send:
					payload = append(payload, m...)
				default:
				}
			}
			if !flush(payload) {
				return
			}
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if err := conn.WriteControl(
				websocket.PingMessage, nil,
				time.Now().Add(writeWait),
			); err != nil {
				return
			}
		}
	}
}
