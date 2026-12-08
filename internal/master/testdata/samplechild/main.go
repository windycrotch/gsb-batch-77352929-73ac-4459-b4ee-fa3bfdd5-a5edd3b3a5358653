// Command samplechild is a deterministic stand-in for a nodepass tunnel child
// process, used by the master lifecycle tests. It is intentionally tiny:
//
//   - it stays alive (printing periodic CHECK_POINT lines like a real tunnel)
//     until it receives SIGTERM/SIGINT or its parent context kills it;
//   - NP_CHILD_FAIL=1 makes it exit non-zero immediately (start failure /
//     runtime crash simulation);
//   - NP_CHILD_FAIL_ONCE=1 makes the first invocation fail and subsequent ones
//     succeed, coordinated through a file named by NP_CHILD_FAIL_FILE.
//
// It binds a real TCP socket on the port in its URL so tests can assert that
// at most one live process per instance occupies the port.
package main

import (
	"context"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	if os.Getenv("NP_CHILD_FAIL") == "1" {
		fmt.Fprintln(os.Stderr, "Client error: simulated start failure")
		os.Exit(1)
	}

	if flagFile := os.Getenv("NP_CHILD_FAIL_FILE"); flagFile != "" {
		if _, err := os.Stat(flagFile); err == nil {
			// First launch: consume the marker and fail.
			os.Remove(flagFile)
			fmt.Fprintln(os.Stderr, "Client error: simulated one-shot failure")
			os.Exit(1)
		}
	}

	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: samplechild <url>")
		os.Exit(2)
	}

	parsed, err := url.Parse(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, "bad url:", err)
		os.Exit(2)
	}

	// Bind the tunnel port to prove exclusive occupancy. A short retry loop
	// tolerates the brief window where a just-stopped predecessor's socket has
	// not fully released the address; SO_REUSEADDR (set via ListenConfig)
	// keeps that window minimal across rapid restarts.
	port := parsed.Port()
	if port == "" {
		port = "0"
	}
	lc := net.ListenConfig{Control: reuseAddrControl}
	var ln net.Listener
	deadline := time.Now().Add(3 * time.Second)
	for {
		ln, err = lc.Listen(context.Background(), "tcp", "127.0.0.1:"+port)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			fmt.Fprintln(os.Stderr, "Server error: listen failed:", err)
			os.Exit(1)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer ln.Close()

	// Fail AFTER a successful bind when requested (runtime crash model).
	if os.Getenv("NP_CHILD_CRASH_AFTER_BIND") == "1" {
		go func() {
			time.Sleep(300 * time.Millisecond)
			fmt.Fprintln(os.Stderr, "Server error: simulated runtime crash")
			os.Exit(1)
		}()
	}

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	boundPort := 0
	if ok {
		boundPort = tcpAddr.Port
	}
	fmt.Printf("samplechild started pid=%d port=%d\n", os.Getpid(), boundPort)

	// Emit CHECK_POINT lines in the exact format the master parses, at a
	// fast cadence so heartbeat logic is exercised quickly under tests.
	stop := make(chan struct{})
	go func() {
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				fmt.Printf("CHECK_POINT|MODE=0|PING=1ms|POOL=1|TCPS=0|UDPS=0|TCPRX=0|TCPTX=0|UDPRX=0|UDPTX=0\n")
			case <-stop:
				return
			}
		}
	}()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)

	sig := <-sigCh
	close(stop)
	fmt.Println("samplechild exiting on signal:", sig.String())
	os.Exit(0)
}
