package connector

import (
	"github.com/pengzj/swift/connector/option"
	"github.com/pengzj/swift/connector/tcp"
	"github.com/pengzj/swift/connector/websocket"
)

// Socket is the transport lifecycle contract implemented by TCP and
// WebSocket listeners.
type Socket interface {
	Start(host string, port string)
	Close()
}

type Connector struct {
	option   *option.ConnectorOption
	socket   Socket
	connType string
	host     string
	port     string
}

func (connector *Connector) SetOption(option *option.ConnectorOption) {
	connector.option = option
}

// Start constructs the transport for connType and serves it in the
// background. The hub no longer needs a pump goroutine: registration and
// removal are synchronous under its internal lock.
func (connector *Connector) Start(connType, host, port string) {
	connector.connType = connType
	connector.host = host
	connector.port = port

	switch connType {
	case "tcp":
		connector.socket = &tcp.TcpSocket{}
	case "ws":
		connector.socket = &websocket.WebSocket{}
	}

	go connector.socket.Start(host, port)
}

// Close stops accepting new connections. Existing sessions are drained by
// hub.Stop during application shutdown.
func (connector *Connector) Close() {
	if connector.socket != nil {
		connector.socket.Close()
	}
}
