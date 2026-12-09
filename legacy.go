package main

import (
	"io"
	"net"
	"time"

	"github.com/esrrhs/gohome/common"
	"github.com/esrrhs/gohome/loggo"
	"github.com/esrrhs/gohome/network"
)

// process is the original per-connection entry point kept for compatibility
// with the repository's baseline tests (main_test.go drives its own accept
// loop and calls process directly). The production binary uses
// internal/sockd.Server, which adds session accounting and bounded drain.
func process(conn *net.TCPConn, user string, password string) {
	defer common.CrashLog()

	var err error
	if err = network.Sock5HandshakeBy(conn, user, password); err != nil {
		loggo.Error("socks handshake: %s", err)
		_ = conn.Close()
		return
	}
	_, targetAddr, err := network.Sock5GetRequest(conn)
	if err != nil {
		loggo.Error("error getting request: %s", err)
		_ = conn.Close()
		return
	}
	// Sending connection established message immediately to client.
	// This saves some round trip time for creating socks connection with the client.
	// But if connection failed, the client will get connection reset error.
	_, err = conn.Write([]byte{0x05, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x08, 0x43})
	if err != nil {
		loggo.Error("send connection confirmation: %s", err)
		_ = conn.Close()
		return
	}

	loggo.Info("accept new sock5 conn: %s", targetAddr)

	tcpsrcaddr := conn.RemoteAddr().String()
	loggo.Info("client accept new direct local tcp %s -> %s", tcpsrcaddr, targetAddr)

	targetconn, err := net.DialTimeout("tcp", targetAddr, 10*time.Second)
	if err != nil {
		loggo.Info("direct local tcp dial fail: %s %s", targetAddr, err.Error())
		_ = conn.Close()
		return
	}

	go transfer(conn, targetconn, tcpsrcaddr, targetconn.RemoteAddr().String())
	go transfer(targetconn, conn, targetconn.RemoteAddr().String(), tcpsrcaddr)

	loggo.Info("client accept new direct local tcp ok %s -> %s", tcpsrcaddr, targetAddr)
}

func transfer(destination io.WriteCloser, source io.ReadCloser, dst string, src string) {
	defer common.CrashLog()

	defer destination.Close()
	defer source.Close()
	loggo.Info("client begin transfer from %s -> %s", src, dst)
	_, _ = io.Copy(destination, source)
	loggo.Info("client end transfer from %s -> %s", src, dst)
}
