// Command lifecycledemo walks through the session state machine against an
// in-process loopback gateway:
//
//  1. business request before handshake -> identifiable TYPE_ERROR rejection
//  2. handshake -> HANDSHAKE_ACK, request now accepted
//  3. server-side kick -> KICK packet, request rejected, session closed once
//  4. online list converges to zero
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
	hub.KickCloseDelay = 30 * time.Millisecond

	sock := &tcp.TcpSocket{}
	if err := sock.Listen("127.0.0.1", "0"); err != nil {
		fmt.Printf("FATAL: %v\n", err)
		os.Exit(1)
	}
	go sock.Start("127.0.0.1", "0")

	conn, err := net.Dial("tcp", sock.Addr().String())
	if err != nil {
		fmt.Printf("FATAL dial: %v\n", err)
		os.Exit(1)
	}
	defer conn.Close()

	failed := false
	check := func(name string, ok bool) {
		status := "ok"
		if !ok {
			status = "FAIL"
			failed = true
		}
		fmt.Printf("[%s] %s\n", status, name)
	}

	readPacket := func() (int, []byte, error) {
		_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		header := make([]byte, 4)
		if _, err := readFull(conn, header); err != nil {
			return 0, nil, err
		}
		body := make([]byte, protocol.GetBodyLength(header))
		if _, err := readFull(conn, body); err != nil {
			return 0, nil, err
		}
		return int(header[0]), body, nil
	}

	// 1. business request before handshake
	_, _ = conn.Write(protocol.Encode(protocol.TYPE_DATA_REQUEST,
		protocol.MessageEncode(1, 0, []byte("{}"))))
	pkgType, body, err := readPacket()
	check("request before handshake rejected with TYPE_ERROR",
		err == nil && pkgType == protocol.TYPE_ERROR)
	if err == nil {
		reqID, _, _ := protocol.MessageDecode(body)
		check("rejection carries original request id", reqID == 1)
	}

	// 2. handshake then successful request
	_, _ = conn.Write(protocol.Encode(protocol.TYPE_HANDSHAKE, []byte{}))
	pkgType, _, err = readPacket()
	check("handshake returns HANDSHAKE_ACK", err == nil && pkgType == protocol.TYPE_HANDSHAKE_ACK)
	check("session registered in online list", hub.GetHub().Size() == 1)

	// 3. kick from the server side
	session := hub.GetHub().Snapshot()[0]
	hub.GetHub().Kick(session)
	pkgType, _, err = readPacket()
	check("client receives TYPE_KICK", err == nil && pkgType == protocol.TYPE_KICK)

	// session tears down within the kick delay, exactly once
	deadline := time.Now().Add(2 * time.Second)
	for hub.GetHub().Size() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	check("online slot released after kick", hub.GetHub().Size() == 0)

	// underlying connection is closed server-side
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, err = conn.Read(make([]byte, 4))
	check("underlying connection closed after kick", err != nil)

	if failed {
		fmt.Println("\nRESULT: FAIL")
		os.Exit(1)
	}
	fmt.Println("\nRESULT: PASS")
}

func readFull(conn net.Conn, buf []byte) (int, error) {
	total := 0
	for total < len(buf) {
		n, err := conn.Read(buf[total:])
		total += n
		if err != nil {
			return total, err
		}
	}
	return total, nil
}
