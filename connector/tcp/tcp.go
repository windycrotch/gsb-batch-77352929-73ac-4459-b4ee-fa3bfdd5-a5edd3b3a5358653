package tcp

import (
	"bytes"
	"net"
	"sync"
	"time"

	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/logger"
	"github.com/pengzj/swift/protocol"
)

var (
	// HeartbeatInterval is the read-idle timeout and heartbeat tick period.
	// A peer that sends nothing for this long is considered dead and its
	// session is closed by the read pump. Exported so tests can shrink it.
	HeartbeatInterval = 10 * time.Second

	// writeWait bounds a single socket write.
	writeWait = 5 * time.Second

	// maxBodySize matches the 3-byte length field limit documented by the
	// protocol (16MB). Oversized frames are treated as protocol errors.
	maxBodySize = 16 * 1024 * 1024
)

// TcpSocket listens for raw TCP game clients.
type TcpSocket struct {
	listener  net.Listener
	closeOnce sync.Once
}

// Addr returns the bound listener address, useful for tests that bind port 0.
func (socket *TcpSocket) Addr() net.Addr {
	if socket.listener == nil {
		return nil
	}
	return socket.listener.Addr()
}

// Listen binds the listener synchronously so the address is published before
// any goroutine starts, avoiding a start-up data race on the field.
func (socket *TcpSocket) Listen(host, port string) error {
	l, err := net.Listen("tcp", net.JoinHostPort(host, port))
	if err != nil {
		return err
	}
	socket.listener = l
	return nil
}

// listen is retained as an unexported alias for in-package callers.
func (socket *TcpSocket) listen(host, port string) error {
	return socket.Listen(host, port)
}

func (socket *TcpSocket) Start(host, port string) {
	if socket.listener == nil {
		if err := socket.listen(host, port); err != nil {
			logger.Fatal(err)
			return
		}
	}
	listener := socket.listener

	h := hub.GetHub()
	for {
		conn, err := listener.Accept()
		if err != nil {
			// Listener closed (shutdown or Close): leave the loop quietly.
			return
		}

		// Refuse new connections the moment shutdown has started, instead of
		// registering a session that would have to be drained immediately.
		if h.IsStopped() {
			_ = conn.Close()
			continue
		}

		if tcpConn, ok := conn.(*net.TCPConn); ok {
			_ = tcpConn.SetNoDelay(true)
			_ = tcpConn.SetKeepAlive(true)
		}

		session := hub.NewSession(hub.UniqueId(), conn)
		if session == nil {
			// Hub rejected the registration (shutdown raced the accept).
			_ = conn.Close()
			continue
		}

		go readPump(session)
		go writePump(session)
	}
}

// readIdleTimeout is how long a peer may stay silent. It is longer than the
// heartbeat tick so one delayed tick never kills a healthy connection; only
// genuine client silence exhausts it.
func readIdleTimeout() time.Duration {
	return HeartbeatInterval + HeartbeatInterval/2
}

// readPump owns inbound frames. It closes the session on any read error,
// including the idle timeout; session.Close is idempotent so a simultaneous
// write-pump failure is harmless.
func readPump(session *hub.Session) {
	defer session.Close()
	conn := session.Conn.(net.Conn)

	headerLength := protocol.GetHeadLength()
	var buffer []byte

	for {
		_ = conn.SetReadDeadline(time.Now().Add(readIdleTimeout()))
		tmp := make([]byte, 4096)
		n, err := conn.Read(tmp)
		if err != nil {
			return
		}

		buffer = append(buffer, tmp[:n]...)

		// Frame: 4-byte header (type + 3-byte big-endian body length) + body.
		for len(buffer) >= headerLength {
			bodyLength := protocol.GetBodyLength(buffer)
			if bodyLength > maxBodySize {
				return // malformed/oversized frame, tear down
			}
			totalLength := headerLength + bodyLength
			if len(buffer) < totalLength {
				break // wait for the rest of the frame
			}

			message := make([]byte, totalLength)
			copy(message, buffer[:totalLength])
			buffer = buffer[totalLength:]

			session.HandleData(message)
		}
	}
}

// writePump owns every write to the socket. It exits when the session is
// closed (session.Done) or a write fails; queued messages left at that point
// are intentionally discarded.
func writePump(session *hub.Session) {
	defer session.Close()
	conn := session.Conn.(net.Conn)

	ticker := time.NewTicker(HeartbeatInterval)
	defer ticker.Stop()

	var buffer bytes.Buffer

	flush := func() bool {
		if buffer.Len() == 0 {
			return true
		}
		_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
		if _, err := conn.Write(buffer.Bytes()); err != nil {
			return false
		}
		buffer.Reset()
		return true
	}

	for {
		select {
		case <-session.Done():
			return
		case message := <-session.Send:
			buffer.Write(message)
			// Coalesce everything else already queued into one syscall.
			drained := len(session.Send)
			for i := 0; i < drained; i++ {
				select {
				case m := <-session.Send:
					buffer.Write(m)
				default:
				}
			}
			if !flush() {
				return
			}
		case <-ticker.C:
			_ = conn.SetWriteDeadline(time.Now().Add(writeWait))
			if _, err := conn.Write(protocol.Encode(protocol.TYPE_HEARTBEAT, []byte{})); err != nil {
				return
			}
		}
	}
}

// Close stops the listener so Accept returns and no new connections are
// accepted. Existing sessions are drained separately by hub.Stop.
func (socket *TcpSocket) Close() {
	socket.closeOnce.Do(func() {
		if socket.listener != nil {
			_ = socket.listener.Close()
		}
	})
}
