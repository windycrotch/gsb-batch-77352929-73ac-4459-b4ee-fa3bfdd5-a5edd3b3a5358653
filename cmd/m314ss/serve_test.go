package main

// This test drives the exact production serve wiring (serveBatch ->
// subtitles.NewService -> http.Server -> ordered Service.Shutdown +
// http.Server.Shutdown) over a real TCP listener with the in-process fake
// subtitle source. It proves the CLI entrypoint's shutdown choreography
// converges an in-flight batch to an explicit 503 and drains downloads.
//
// The signal branch of runBatchServer is covered by a compiled-binary smoke
// (SIGINT/CTRL_BREAK) run by the task's repeatable harness; here ctx
// cancellation triggers the identical post-select drain sequence.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	subtitles "github.com/m314dev/m314ss"
	"github.com/m314dev/m314ss/fakesub"
	"github.com/m314dev/subapi"
)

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

func waitHealth(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	client := &http.Client{Timeout: time.Second}
	for time.Now().Before(deadline) {
		resp, err := client.Get("http://" + addr + "/health")
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode == http.StatusOK && strings.Contains(string(body), `"accepting":true`) {
				return
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("server at %s never became healthy", addr)
}

func TestServeBatchDrainsInFlightOnStop(t *testing.T) {
	onsets, _ := fakesub.GridSpeech(80, 4, 2, 0)
	specs := make([]fakesub.Spec, 0, 8)
	for i := 0; i < 8; i++ {
		specs = append(specs, fakesub.Spec{
			ID:      fmt.Sprintf("slow-%02d", i),
			Release: fmt.Sprintf("slow-%02d.wrong.srt", i),
			Wrong:   true,
			Delay:   3 * time.Second,
		})
	}
	src := fakesub.New("serve-wiring-fake", specs...)

	addr := freeTCPAddr(t)
	logger := log.New(io.Discard, "", 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- serveBatch(ctx, addr, []subapi.Source{src}, logger)
	}()
	waitHealth(t, addr)

	// One batch whose downloads block for 3s each; the worker cap is 4.
	reqBody, _ := json.Marshal(subtitles.Request{
		Lang:          "en",
		Onsets:        onsets,
		MaxCandidates: 8,
		MaxPerSource:  8,
		Concurrency:   4,
	})

	var (
		wg         sync.WaitGroup
		statusCode int
		respBody   []byte
		postErr    error
	)
	wg.Add(1)
	go func() {
		defer wg.Done()
		client := &http.Client{} // no client timeout: the server must answer cancellation
		resp, err := client.Post("http://"+addr+"/subtitle", "application/json",
			bytes.NewReader(reqBody))
		if err != nil {
			postErr = err
			return
		}
		defer resp.Body.Close()
		statusCode = resp.StatusCode
		respBody, _ = io.ReadAll(resp.Body)
	}()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && src.InFlight() < 4 {
		time.Sleep(2 * time.Millisecond)
	}
	if got := src.InFlight(); got < 4 {
		t.Fatalf("expected 4 in-flight downloads before stop, got %d (fetches=%d)",
			got, src.FetchCalls())
	}

	stopStart := time.Now()
	cancel() // equivalent to the signal branch's stop trigger

	// The in-flight POST must converge to an explicit 503 well inside 5s.
	postDone := make(chan struct{})
	go func() { wg.Wait(); close(postDone) }()
	select {
	case <-postDone:
	case <-time.After(5 * time.Second):
		t.Fatal("in-flight POST did not converge within 5s of stop")
	}
	if postErr != nil {
		t.Fatalf("in-flight POST failed at transport after stop: %v", postErr)
	}
	if statusCode != http.StatusServiceUnavailable {
		t.Fatalf("in-flight POST status=%d want 503; body=%s", statusCode, respBody)
	}
	t.Logf("in-flight request converged to 503 in %v; body=%s", time.Since(stopStart), respBody)

	if !src.WaitDrained(2 * time.Second) {
		t.Fatalf("residual downloads after stop: inFlight=%d", src.InFlight())
	}
	if got := src.InFlight(); got != 0 {
		t.Fatalf("residual in-flight downloads: %d", got)
	}

	// serveBatch must return promptly after the ordered drain.
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("serveBatch returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serveBatch did not return within 5s of stop")
	}

	// The listener is closed: a new request fails at the transport.
	client := &http.Client{Timeout: 2 * time.Second}
	if _, err := client.Get("http://" + addr + "/health"); err == nil {
		t.Fatal("new request after serve stop unexpectedly succeeded")
	}
}
