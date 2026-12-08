// Command shutdowndemo starts an in-process TCP gateway with live sessions,
// then triggers a graceful shutdown exactly the way the application does,
// measuring drain time and total process-exit time.
package main

import (
	"fmt"
	"net"
	"os"
	"time"

	"github.com/pengzj/swift/connector/tcp"
	"github.com/pengzj/swift/hub"
	"github.com/pengzj/swift/protocol"
)

func main() {
	hub.ResetForTest()
	sock := &tcp.TcpSocket{}
	if err := sock.Listen("127.0.0.1", "0"); err != nil {
		fmt.Printf("FATAL: %v\n", err)
		os.Exit(1)
	}
	go sock.Start("127.0.0.1", "0")
	addr := sock.Addr().String()

	const n = 100
	conns := make([]net.Conn, 0, n)
	for i := 0; i < n; i++ {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			fmt.Printf("FATAL dial: %v\n", err)
			os.Exit(1)
		}
		if _, err := c.Write(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{})); err != nil {
			fmt.Printf("FATAL handshake write: %v\n", err)
			os.Exit(1)
		}
		conns = append(conns, c)
	}
	for wait := time.Now().Add(3 * time.Second); hub.GetHub().Size() != n; {
		if time.Now().After(wait) {
			fmt.Printf("FATAL: only %d/%d sessions registered\n", hub.GetHub().Size(), n)
			os.Exit(1)
		}
		time.Sleep(5 * time.Millisecond)
	}
	// drain handshake acks
	buf := make([]byte, 256)
	for _, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Read(buf); err != nil {
			fmt.Printf("FATAL reading ack: %v\n", err)
			os.Exit(1)
		}
	}
	fmt.Printf("steady state: %d online\n", hub.GetHub().Size())

	// Mirror Application.Shutdown ordering and budgets.
	start := time.Now()
	sock.Close()        // 1. stop accepting new connections
	hub.GetHub().Stop() // 2. drain all sessions (bounded 2s internally)
	drain := time.Since(start)
	fmt.Printf("drain: %v, remaining online: %d\n", drain, hub.GetHub().Size())

	allClosed := true
	for _, c := range conns {
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := c.Read(buf); err == nil {
			allClosed = false
		}
	}
	total := time.Since(start)
	fmt.Printf("all client sockets observed closed: %v, total: %v\n", allClosed, total)

	if hub.GetHub().Size() != 0 || !allClosed || drain > 2*time.Second || total > 3*time.Second {
		fmt.Println("RESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("RESULT: PASS")
}
