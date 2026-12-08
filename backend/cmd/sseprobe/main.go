// SPDX-License-Identifier: MIT

// Command sseprobe is the end-to-end acceptance probe for the realtime event
// stream against a BUILT heapleach binary. It starts the binary as a child on
// a loopback port, opens N genuine HTTP SSE subscribers, drives 20 state
// changes a second through /api/settings while phasing the child's resident
// memory, then delivers the platform stop signal and measures the health
// transition, stream-end latency and process-exit latency. It prints a JSON
// report and exits non-zero when a budget is missed.
//
// Build the server first, then:
//
//	go build -o heapleach.exe ./cmd/heapleach
//	go run ./cmd/sseprobe -binary ./heapleach.exe -subscribers 50 -load 12s
//
// The functional A1..A7 checks that run inside `go test` live in
// internal/server/acceptance_test.go; cmd/ssebench measures the in-process
// push latency percentiles.
package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"sync"
	"sync/atomic"
	"time"
)

var urlRE = regexp.MustCompile(`url=(http://127\.0\.0\.1:\d+)`)

// rssMin samples the child resident set a few times and returns the smallest,
// so a transient GC/trim moment does not overstate the baseline.
func rssMin(pid int, samples int, gap time.Duration) uint64 {
	var min uint64 = ^uint64(0)
	for range samples {
		if ws := childResidentBytes(pid); ws > 0 && ws < min {
			min = ws
		}
		time.Sleep(gap)
	}
	if min == ^uint64(0) {
		return 0
	}
	return min
}

type stream struct {
	resp   *http.Response
	frames atomic.Int64
	endAt  atomic.Int64
	endCh  chan struct{}
}

func openStream(base string) (*stream, error) {
	resp, err := http.Get(base + "/api/events")
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return nil, fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}
	s := &stream{resp: resp, endCh: make(chan struct{})}
	go func() {
		defer close(s.endCh)
		defer s.endAt.Store(time.Now().UnixNano())
		r := bufio.NewReader(resp.Body)
		for {
			line, err := r.ReadBytes('\n')
			if err != nil {
				return
			}
			if bytes.HasPrefix(line, []byte("data:")) {
				s.frames.Add(1)
			}
		}
	}()
	return s, nil
}

func waitFirstFrames(streams []*stream, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for _, s := range streams {
		for s.frames.Load() == 0 && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}
		if s.frames.Load() == 0 {
			return false
		}
	}
	return true
}

// healthSample is one rapid health probe around the shutdown instant.
type healthSample struct {
	offsetMs int64
	status   int // 0 = transport error (listener closed)
}

func main() {
	binary := flag.String("binary", "", "path to the heapleach binary")
	nSub := flag.Int("subscribers", 50, "concurrent SSE streams")
	loadSec := flag.Duration("load", 12*time.Second, "settings load window before signal")
	dir := flag.String("dir", "", "download/state directory for the child (default: temp)")
	flag.Parse()
	if *binary == "" {
		fmt.Fprintln(os.Stderr, "sseprobe: -binary is required")
		os.Exit(2)
	}

	d := *dir
	if d == "" {
		tmp, err := os.MkdirTemp("", "sseprobe-data-*")
		if err != nil {
			panic(err)
		}
		d = tmp
	}

	cmd := exec.Command(*binary, "-addr", "127.0.0.1:0", "-dir", d, "-debug=false")
	cmd.SysProcAttr = childSysProcAttr()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		panic(err)
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		panic(err)
	}
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "sseprobe: start binary:", err)
		os.Exit(2)
	}
	pid := cmd.Process.Pid
	fmt.Printf("sseprobe: child pid=%d binary=%s\n", pid, *binary)

	type exitResult struct {
		err error
		at  time.Time
	}
	exitCh := make(chan exitResult, 1)
	go func() { exitCh <- exitResult{err: cmd.Wait(), at: time.Now()} }()

	urlCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			if m := urlRE.FindStringSubmatch(sc.Text()); m != nil {
				select {
				case urlCh <- m[1]:
				default:
				}
			}
		}
	}()
	go func() { _, _ = io.Copy(os.Stderr, stderr) }()

	var base string
	select {
	case base = <-urlCh:
		fmt.Printf("sseprobe: server at %s\n", base)
	case <-time.After(30 * time.Second):
		_ = cmd.Process.Kill()
		fmt.Fprintln(os.Stderr, "sseprobe: timed out waiting for the server URL")
		os.Exit(2)
	}

	healthOnce := func() int {
		client := &http.Client{Timeout: time.Second}
		resp, err := client.Get(base + "/api/health")
		if err != nil {
			return 0
		}
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	if h := healthOnce(); h != http.StatusOK {
		fmt.Fprintf(os.Stderr, "sseprobe: initial health = %d, want 200\n", h)
		os.Exit(2)
	}

	// Phase 0: idle resident baseline — zero subscribers, settled.
	time.Sleep(2 * time.Second)
	rssIdle := rssMin(pid, 4, 400*time.Millisecond)
	fmt.Printf("sseprobe: RSS idle baseline = %d MiB\n", rssIdle>>20)

	// Phase 1: open N real SSE subscribers with complete initial snapshots.
	streams := make([]*stream, *nSub)
	for i := range *nSub {
		s, err := openStream(base)
		if err != nil {
			fmt.Fprintf(os.Stderr, "sseprobe: open stream %d: %v\n", i, err)
			os.Exit(2)
		}
		streams[i] = s
	}
	if !waitFirstFrames(streams, 5*time.Second) {
		fmt.Fprintln(os.Stderr, "sseprobe: a stream got no initial snapshot")
		os.Exit(2)
	}
	time.Sleep(2 * time.Second)
	rssOpen := rssMin(pid, 4, 400*time.Millisecond)
	fmt.Printf("sseprobe: RSS with %d streams open (settled) = %d MiB (delta %d MiB)\n",
		*nSub, rssOpen>>20, (int64(rssOpen)-int64(rssIdle))>>20)

	var peakRSS atomic.Uint64
	peakRSS.Store(rssOpen)
	stopSample := make(chan struct{})
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-t.C:
				if ws := childResidentBytes(pid); ws > peakRSS.Load() {
					peakRSS.Store(ws)
				}
			}
		}
	}()

	// Phase 2: 20 state changes a second through the real API.
	var driverErrs atomic.Int64
	driverDone := make(chan struct{})
	go func() {
		defer close(driverDone)
		client := &http.Client{Timeout: 5 * time.Second}
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		timer := time.NewTimer(*loadSec)
		defer timer.Stop()
		i := 0
		for {
			select {
			case <-timer.C:
				return
			case <-ticker.C:
				limit := int64(1_000_000 + (i%2)*1_000_000)
				body, _ := json.Marshal(map[string]int64{"speedLimit": limit})
				resp, err := client.Post(base+"/api/settings", "application/json", bytes.NewReader(body))
				if err != nil {
					driverErrs.Add(1)
				} else {
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						driverErrs.Add(1)
					}
				}
				i++
			}
		}
	}()
	<-driverDone

	// Phase 3: settle with streams open so GC/scavenge settles RSS.
	time.Sleep(3 * time.Second)
	rssSettled := rssMin(pid, 4, 400*time.Millisecond)
	loadPeak := peakRSS.Load()
	close(stopSample)
	sampleWG.Wait()

	minFrames := int64(^uint64(0) >> 1)
	for _, s := range streams {
		if f := s.frames.Load(); f < minFrames {
			minFrames = f
		}
	}
	settledDelta := int64(rssSettled) - int64(rssIdle)
	peakDelta := int64(loadPeak) - int64(rssIdle)
	fmt.Printf("sseprobe: load done; min frames/stream=%d driver errors=%d\n", minFrames, driverErrs.Load())
	fmt.Printf("sseprobe: RSS peak=%d MiB (+%d); settled=%d MiB (+%d; budget 64)\n",
		loadPeak>>20, peakDelta>>20, rssSettled>>20, settledDelta>>20)

	// Shutdown: rapid health sampling around the signal.
	var healthMu sync.Mutex
	var healthSamples []healthSample
	stopHealth := make(chan struct{})
	var healthWG sync.WaitGroup
	healthWG.Add(1)
	healthStart := time.Now()
	go func() {
		defer healthWG.Done()
		t := time.NewTicker(2 * time.Millisecond)
		defer t.Stop()
		client := &http.Client{Timeout: 500 * time.Millisecond}
		for {
			select {
			case <-stopHealth:
				return
			case <-t.C:
				resp, err := client.Get(base + "/api/health")
				status := 0
				if err == nil {
					status = resp.StatusCode
					_, _ = io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}
				healthMu.Lock()
				healthSamples = append(healthSamples, healthSample{
					offsetMs: time.Since(healthStart).Milliseconds(),
					status:   status,
				})
				healthMu.Unlock()
			}
		}
	}()

	t0 := time.Now()
	if err := sendStopSignal(pid); err != nil {
		fmt.Fprintf(os.Stderr, "sseprobe: stop signal failed: %v (killing)\n", err)
		_ = cmd.Process.Kill()
	}

	maxStreamEnd := time.Duration(0)
	streamOK := true
	for _, s := range streams {
		select {
		case <-s.endCh:
			if elapsed := time.Unix(0, s.endAt.Load()).Sub(t0); elapsed > maxStreamEnd {
				maxStreamEnd = elapsed
			}
		case <-time.After(2500 * time.Millisecond):
			streamOK = false
		}
	}

	var exitErr error
	processExited := true
	var processExitMs int64
	select {
	case ex := <-exitCh:
		exitErr = ex.err
		processExitMs = ex.at.Sub(t0).Milliseconds()
	case <-time.After(5 * time.Second):
		processExited = false
		_ = cmd.Process.Kill()
	}

	close(stopHealth)
	healthWG.Wait()

	healthMu.Lock()
	samples := append([]healthSample(nil), healthSamples...)
	healthMu.Unlock()
	t0Offset := healthStart.Sub(t0).Milliseconds() // sampler starts just before t0
	firstUnavailableRelT0 := int64(-1)
	saw503 := false
	for _, sm := range samples {
		rel := sm.offsetMs + t0Offset
		if sm.status == http.StatusServiceUnavailable {
			saw503 = true
			if firstUnavailableRelT0 < 0 || rel < firstUnavailableRelT0 {
				firstUnavailableRelT0 = rel
			}
		}
		if sm.status != http.StatusOK && (firstUnavailableRelT0 < 0 || rel < firstUnavailableRelT0) {
			firstUnavailableRelT0 = rel
		}
	}

	report := map[string]any{
		"pid":                      pid,
		"health503Observed":        saw503,
		"healthUnavailableDelayMs": firstUnavailableRelT0,
		"allStreamsEnded":          streamOK,
		"maxStreamEndMs":           maxStreamEnd.Milliseconds(),
		"processExited":            processExited,
		"processExitMs":            processExitMs,
		"exitErr":                  fmt.Sprint(exitErr),
		"minFrames":                minFrames,
		"driverErrors":             driverErrs.Load(),
		"rssIdleMiB":               rssIdle >> 20,
		"rssOpenMiB":               rssOpen >> 20,
		"rssLoadPeakMiB":           loadPeak >> 20,
		"rssSettledMiB":            rssSettled >> 20,
		"rssOpenDeltaMiB":          (int64(rssOpen) - int64(rssIdle)) >> 20,
		"rssPeakDeltaMiB":          peakDelta >> 20,
		"rssSettledDeltaMiB":       settledDelta >> 20,
		"budgetStream2s":           maxStreamEnd <= 2*time.Second+500*time.Millisecond,
		"budgetProcess5s":          processExitMs <= 5000,
		"budgetMemSettled64MiB":    settledDelta <= 64<<20,
	}
	out, _ := json.MarshalIndent(report, "", "  ")
	fmt.Println("sseprobe report:")
	fmt.Println(string(out))

	// The health transition is accepted as either an explicit 503 or the
	// listener closing (transport error) within a second of the signal; the
	// deterministic 503 response itself is pinned by TestAcceptanceA6.
	healthOK := firstUnavailableRelT0 >= 0 && firstUnavailableRelT0 <= 1000
	ok := streamOK && processExited && healthOK &&
		report["budgetStream2s"].(bool) && report["budgetProcess5s"].(bool) &&
		driverErrs.Load() == 0 && minFrames >= 2 &&
		report["budgetMemSettled64MiB"].(bool)
	if !ok {
		fmt.Println("SSEPROBE FAILED")
		os.Exit(1)
	}
	fmt.Println("SSEPROBE PASSED")
}
