package api

import (
	"bufio"
	"context"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/b0bbywan/go-odio-api/backend"
	"github.com/b0bbywan/go-odio-api/config"
)

// freeTCPAddr asks the OS for a free loopback port and returns its address.
func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// TestServer_Run_SIGTERMClosesSSEWithin5s simulates the process termination
// path: cancelling the application context (the main signal handler calls the
// same cancel) must make every SSE connection close within 5 seconds and the
// server Run must return, with subscriptions released by the handler defers.
func TestServer_Run_SIGTERMClosesSSEWithin5s(t *testing.T) {
	addr := freeTCPAddr(t)
	cfg := &config.ApiConfig{
		Enabled: true,
		Port:    0,
		Listens: []string{addr},
		SSE:     &config.SSEConfig{Enabled: true},
	}
	srv := NewServer(cfg, &backend.Backend{})
	if srv == nil {
		t.Fatal("NewServer returned nil")
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	runErr := make(chan error, 1)
	go func() { runErr <- srv.Run(ctx) }()

	// Wait for the listener to accept connections.
	deadline := time.Now().Add(3 * time.Second)
	for {
		c, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = c.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not listen on %s: %v", addr, err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Open a real SSE connection and read the initial connected frame.
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+"/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open SSE: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("SSE status = %d, want 200", resp.StatusCode)
	}

	sc := bufio.NewScanner(resp.Body)
	sawConnected := false
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "event:") && strings.Contains(line, "server.info") {
			sawConnected = true
		}
		if line == "" && sawConnected {
			break
		}
	}
	if !sawConnected {
		t.Fatal("did not receive the initial server.info connected frame")
	}

	// A scanner goroutine signals when the server closes the stream (EOF).
	eof := make(chan struct{})
	go func() {
		for sc.Scan() { // drains the optional "bye" frame until EOF
		}
		close(eof)
	}()

	// Trigger the same shutdown the SIGTERM handler performs.
	start := time.Now()
	cancel()

	select {
	case <-eof:
		elapsed := time.Since(start)
		t.Logf("SSE stream closed %.0fms after shutdown cancel", float64(elapsed.Milliseconds()))
		if elapsed > 5*time.Second {
			t.Errorf("SSE connection closed after %v, requirement is <= 5s", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SSE connection was not closed within 5s of termination signal")
	}

	select {
	case err := <-runErr:
		if err != nil {
			t.Errorf("Server.Run returned error after shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Server.Run did not return within 5s of shutdown")
	}
}
