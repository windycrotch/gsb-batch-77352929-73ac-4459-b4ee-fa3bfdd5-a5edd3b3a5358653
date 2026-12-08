// Command verifyserver starts the SwiftChat Socket.IO stack wired to an
// in-memory implementation of the message/friend/request services.
//
// It exercises the REAL socket.io server, gateway, adapter and presence
// registry — the same production code paths as main.go — without requiring
// PostgreSQL, Redis, S3 or Google credentials. Identity is injected from the
// handshake query parameters (uid/email) by an auth wrapper that mirrors
// middlewares.SessionMiddleware, so load generators can open authenticated
// connections directly.
//
// Debug endpoints:
//
//	GET /debug/presence  -> {emails, count}        (authoritative roster)
//	GET /debug/store     -> {messages, read_flips}
//	GET /debug/runtime   -> heap/goroutine/RSS stats
//
// Usage:
//
//	go run ./cmd/verifyserver -addr 127.0.0.1:19090
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"github.com/kwa0x2/swiftchat-backend/socket/verify"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:19090", "TCP listen address")
	flag.Parse()

	server, err := verify.Start(*addr)
	if err != nil {
		log.Fatalf("start verifyserver: %v", err)
	}

	fmt.Printf("verifyserver ready at %s (Socket.IO namespace /chat, path /socket.io)\n", server.URL)
	fmt.Println("debug: /debug/presence /debug/store /debug/runtime")

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	fmt.Println("\nshutting down")
	_ = server.Close()
}
