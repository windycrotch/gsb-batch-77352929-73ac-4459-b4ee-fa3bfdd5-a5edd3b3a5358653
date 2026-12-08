package server

import (
	"github.com/pengzj/swift/connector"
	"github.com/pengzj/swift/connector/option"
	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/rpc"
)

type Server struct {
	Type       string `json:"type"`
	ConnType   string `json:"connType"`
	Id         string `json:"id"`
	ClientHost string `json:"clientHost,omitempty"`
	ClientPort string `json:"clientPort,omitempty"`
	Host       string `json:"host"`
	Port       string `json:"port"`
	Frontend   bool   `json:"frontend"`

	IsMaster  bool                 `json:"-"`
	Connector *connector.Connector `json:"-"`
	rpcServer *rpc.RpcServer       `json:"-"`
}

func (server *Server) Start(option *option.ConnectorOption) {
	if server.Frontend {
		server.startServer(option)
	}
	server.startRpcServer()
}

func (server *Server) startServer(option *option.ConnectorOption) {
	server.Connector = new(connector.Connector)
	server.Connector.SetOption(option)
	server.Connector.Start(server.ConnType, server.ClientHost, server.ClientPort)
}

func (server *Server) startRpcServer() {
	server.rpcServer = rpc.GetServer()
	// Serve in the background so Application.Run stays in control of the
	// process lifecycle and can handle stop signals.
	go server.rpcServer.Start(server.Host, server.Port)
}

// Stop performs an ordered, bounded shutdown:
//  1. stop accepting new client connections,
//  2. close every online session and wait for the online list to empty
//     (bounded by hub.DrainTimeout, contract: within 2 seconds),
//  3. stop the internal RPC server.
//
// It is safe to call more than once.
func (server *Server) Stop() {
	if server.Frontend && server.Connector != nil {
		server.Connector.Close()
	}
	hub.GetHub().Stop()
	if server.rpcServer != nil {
		server.rpcServer.Close()
	}
}
