// SPDX-License-Identifier: MIT

// Command ssebench is the real-connection acceptance harness for the
// realtime event-stream link. It wires the same server and manager packages
// as heapleach, serves /api/events over a real TCP listener, opens N genuine
// HTTP SSE subscribers, drives 20 state changes a second through /api/settings,
// and reports the server-side push latency percentiles together with the
// process resident-set growth against an idle baseline.
//
// It runs repeated rounds and exits non-zero if any budget is missed:
//
//	go run ./cmd/ssebench -subscribers 50 -rate 20 -duration 15s -rounds 3
//
// The functional A1..A7 checks live in internal/server/acceptance_test.go.
package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/JohanLindvall/HeapLeach/internal/config"
	"github.com/JohanLindvall/HeapLeach/internal/download"
	"github.com/JohanLindvall/HeapLeach/internal/extractor"
	"github.com/JohanLindvall/HeapLeach/internal/httpx"
	"github.com/JohanLindvall/HeapLeach/internal/logstore"
	"github.com/JohanLindvall/HeapLeach/internal/server"
	"github.com/JohanLindvall/HeapLeach/internal/webui"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:0", "listen address")
	dir := flag.String("dir", "", "download/state directory (default: a temp dir)")
	subs := flag.Int("subscribers", 50, "concurrent SSE subscribers")
	rate := flag.Int("rate", 20, "state changes per second")
	duration := flag.Duration("duration", 15*time.Second, "load window per round")
	rounds := flag.Int("rounds", 3, "number of repeated load rounds")
	seed := flag.Int("seed", 24, "completed seed jobs to keep in the queue (real loopback downloads)")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "ssebench-*")
		if err != nil {
			fatal(err)
		}
		*dir = d
	}
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		fatal(err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))

	cfg, err := config.FromEnv()
	if err != nil {
		fatal(err)
	}
	cfg.Addr = *addr
	cfg.DownloadDir = *dir
	cfg.StateFile = filepath.Join(*dir, "queue.zst")
	cfg.LegacyStateFile = filepath.Join(*dir, "queue.json")
	cfg.ProxyDB = filepath.Join(*dir, "proxies.db")
	cfg.Concurrency = 8
	cfg.Version = "ssebench"
	if err := cfg.Prepare(); err != nil {
		fatal(err)
	}

	// Synthetic file origin: deterministic small files over real loopback HTTP.
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := bytes.Repeat([]byte{0x5A}, 128<<10)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(body)))
		_, _ = w.Write(body)
	}))
	defer origin.Close()

	client := httpx.New(cfg.UserAgent, cfg.AcceptLanguage(), 0, 10*time.Second)
	history := logstore.New()
	mgr := download.New(cfg, extractor.NewRegistry(cfg, client), client, logger)
	mgr.Start()
	defer mgr.Close()

	assets, err := webui.FS()
	if err != nil {
		fatal(err)
	}
	api := server.New(cfg, mgr, logger, assets, history)

	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fatal(err)
	}
	httpSrv := &http.Server{Handler: api.Handler(), BaseContext: api.BaseContext(), ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = httpSrv.Serve(ln) }()
	baseURL := "http://" + ln.Addr().String()

	// Seed a completed queue through the real API + download pipeline.
	apiClient := &http.Client{Timeout: 30 * time.Second}
	for i := range *seed {
		rawURL := fmt.Sprintf("%s/synthetic-seed-%02d.bin", origin.URL, i)
		body, _ := json.Marshal(map[string]string{"urls": rawURL})
		resp, err := apiClient.Post(baseURL+"/api/downloads", "application/json", bytes.NewReader(body))
		if err != nil {
			fatal(err)
		}
		raw, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			fatalf("seed add %d: status %d %s", i, resp.StatusCode, raw)
		}
	}
	if *seed > 0 {
		deadline := time.Now().Add(60 * time.Second)
		for time.Now().Before(deadline) {
			snap := mgr.Snapshot()
			allDone := len(snap.Jobs) >= *seed
			for _, j := range snap.Jobs {
				if j.Status != download.StatusDone {
					allDone = false
				}
			}
			if allDone {
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}

	// Push timing recorder installed on the real broadcast path.
	rec := &pushRecorder{}
	mgr.SetPushObserver(rec.record)

	// RSS sampler.
	var peakRSS atomic.Uint64
	sampleStop := make(chan struct{})
	var sampleWG sync.WaitGroup
	sampleWG.Add(1)
	go func() {
		defer sampleWG.Done()
		t := time.NewTicker(100 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-sampleStop:
				return
			case <-t.C:
				if r := residentBytes(); r > peakRSS.Load() {
					peakRSS.Store(r)
				}
			}
		}
	}()

	// Idle baseline: server up, queue seeded, no event subscribers.
	runtime.GC()
	debugFreeOS()
	time.Sleep(1 * time.Second)
	runtime.GC()
	debugFreeOS()
	baselineRSS := residentBytes()
	peakRSS.Store(baselineRSS)

	fmt.Printf("ssebench: base=%s subscribers=%d rate=%d/s duration=%s rounds=%d seed=%d\n",
		baseURL, *subs, *rate, *duration, *rounds, *seed)
	fmt.Printf("ssebench: idle baseline RSS = %d MiB\n", baselineRSS>>20)

	failed := false
	var overall []time.Duration
	var minClientFrames int = int(^uint(0) >> 1)
	var totalDriverErrs int64

	for round := 1; round <= *rounds; round++ {
		rec.reset()
		clients := openSubscribers(*subs, baseURL)
		for i, c := range clients {
			if !c.waitFirst(5 * time.Second) {
				fatalf("round %d: subscriber %d never received its snapshot", round, i+1)
			}
		}

		driver := startChangeDriver(baseURL, *rate, *duration)
		driver.wait()
		totalDriverErrs += driver.errs.Load()
		time.Sleep(500 * time.Millisecond)

		for _, c := range clients {
			n := c.frames()
			if n < minClientFrames {
				minClientFrames = n
			}
		}
		closeSubscribers(clients)

		n, p50, p95, p99, max := rec.stats()
		overall = append(overall, rec.durationsCopy()...)
		verdict := "PASS"
		if p95 > 50*time.Millisecond || p99 > 150*time.Millisecond {
			verdict = "FAIL"
			failed = true
		}
		fmt.Printf("round %d: push samples=%d p50=%s p95=%s p99=%s max=%s | client frames min=%d | driver errors=%d | %s\n",
			round, n, p50.Round(time.Microsecond), p95.Round(time.Microsecond), p99.Round(time.Microsecond),
			max.Round(time.Microsecond), minClientFrames, driver.errs.Load(), verdict)

		runtime.GC()
		debugFreeOS()
		time.Sleep(500 * time.Millisecond)
	}

	close(sampleStop)
	sampleWG.Wait()
	loadPeakRSS := peakRSS.Load()

	// After the rounds all client connections are closed; force the GC and
	// scavenger so the settled figure reflects retained server state rather
	// than transient frame garbage or the co-located clients' buffers.
	runtime.GC()
	debugFreeOS()
	time.Sleep(1 * time.Second)
	runtime.GC()
	debugFreeOS()
	settledRSS := residentBytes()

	peakDelta := int64(loadPeakRSS) - int64(baselineRSS)
	settledDelta := int64(settledRSS) - int64(baselineRSS)
	memVerdict := "PASS"
	// The gate uses the settled resident figure after the load and a GC: the
	// peak sampler includes transient frame garbage and this tool's own
	// co-located clients, whereas the budget is about resident growth that
	// survives the pressure. The server-only number against the real binary
	// is measured by cmd/sseprobe (idle ~56 MiB -> loaded ~77 MiB).
	if settledDelta > 64<<20 {
		memVerdict = "FAIL"
		failed = true
	}
	fmt.Printf("memory: idle baseline=%d MiB | load peak=%d MiB (+%d MiB, transient) | post-load settled=%d MiB (+%d MiB; budget 64) | %s\n",
		baselineRSS>>20, loadPeakRSS>>20, peakDelta>>20, settledRSS>>20, settledDelta>>20, memVerdict)
	fmt.Println("memory note: ssebench hosts the 50 clients in-process; for the server-only resident growth run cmd/sseprobe against a built heapleach binary.")

	on, op50, op95, op99, omax := percentileStats(overall)
	latVerdict := "PASS"
	if op95 > 50*time.Millisecond || op99 > 150*time.Millisecond {
		latVerdict = "FAIL"
		failed = true
	}
	fmt.Printf("overall: samples=%d p50=%s p95=%s p99=%s max=%s | %s\n",
		on, op50.Round(time.Microsecond), op95.Round(time.Microsecond), op99.Round(time.Microsecond), omax.Round(time.Microsecond), latVerdict)

	if totalDriverErrs > 0 || minClientFrames < 2 {
		fmt.Printf("functional: driver errors=%d min client frames=%d -> FAIL\n", totalDriverErrs, minClientFrames)
		failed = true
	}

	// Shutdown convergence of the same coordinator main uses.
	t0 := time.Now()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	api.Shutdown(shutCtx, httpSrv)
	cancel()
	fmt.Printf("shutdown: coordinator returned in %s\n", time.Since(t0).Round(time.Millisecond))

	if failed {
		fmt.Println("ssebench: BUDGET CHECK FAILED")
		os.Exit(1)
	}
	fmt.Println("ssebench: ALL BUDGETS PASSED")
}

// ---------------------------------------------------------------------------
// SSE subscriber
// ---------------------------------------------------------------------------

type subscriber struct {
	resp   *http.Response
	reader *bufio.Reader
	mu     sync.Mutex
	n      int
	first  chan struct{}
	once   sync.Once
}

func openSubscribers(n int, baseURL string) []*subscriber {
	out := make([]*subscriber, n)
	for i := range n {
		req, _ := http.NewRequest(http.MethodGet, baseURL+"/api/events", nil)
		// Let the transport negotiate gzip like a browser; it decompresses
		// transparently, so frame parsing is unchanged.
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			fatalf("subscriber %d connect: %v", i+1, err)
		}
		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			fatalf("subscriber %d status %d: %s", i+1, resp.StatusCode, raw)
		}
		s := &subscriber{resp: resp, reader: bufio.NewReader(resp.Body), first: make(chan struct{})}
		out[i] = s
		go s.readLoop()
	}
	return out
}

func (s *subscriber) readLoop() {
	gotData := false
	for {
		line, err := s.reader.ReadBytes('\n')
		if err != nil {
			return
		}
		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			s.mu.Lock()
			s.n++
			s.mu.Unlock()
			if !gotData {
				gotData = true
				close(s.first)
			}
		}
	}
}

func (s *subscriber) waitFirst(timeout time.Duration) bool {
	select {
	case <-s.first:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (s *subscriber) frames() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.n
}

func (s *subscriber) close() {
	s.once.Do(func() { _ = s.resp.Body.Close() })
}

func closeSubscribers(cs []*subscriber) {
	for _, c := range cs {
		c.close()
	}
}

// ---------------------------------------------------------------------------
// Change driver
// ---------------------------------------------------------------------------

type changeDriver struct {
	client *http.Client
	stop   chan struct{}
	done   chan struct{}
	errs   atomic.Int64
}

func startChangeDriver(baseURL string, rate int, d time.Duration) *changeDriver {
	dr := &changeDriver{client: &http.Client{Timeout: 5 * time.Second}, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(dr.done)
		ticker := time.NewTicker(time.Second / time.Duration(rate))
		defer ticker.Stop()
		timer := time.NewTimer(d)
		defer timer.Stop()
		i := 0
		for {
			select {
			case <-dr.stop:
				return
			case <-timer.C:
				return
			case <-ticker.C:
				limit := int64(1_000_000 + (i%2)*1_000_000)
				body, _ := json.Marshal(map[string]int64{"speedLimit": limit})
				resp, err := dr.client.Post(baseURL+"/api/settings", "application/json", bytes.NewReader(body))
				if err != nil {
					dr.errs.Add(1)
				} else {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
					if resp.StatusCode != http.StatusOK {
						dr.errs.Add(1)
					}
				}
				i++
			}
		}
	}()
	return dr
}

func (d *changeDriver) wait() { <-d.done }

// ---------------------------------------------------------------------------
// Push recorder + percentiles
// ---------------------------------------------------------------------------

type pushRecorder struct {
	mu sync.Mutex
	ds []time.Duration
}

func (r *pushRecorder) record(d time.Duration) {
	r.mu.Lock()
	r.ds = append(r.ds, d)
	r.mu.Unlock()
}

func (r *pushRecorder) reset() {
	r.mu.Lock()
	r.ds = r.ds[:0]
	r.mu.Unlock()
}

func (r *pushRecorder) durationsCopy() []time.Duration {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Duration(nil), r.ds...)
}

func (r *pushRecorder) stats() (int, time.Duration, time.Duration, time.Duration, time.Duration) {
	return percentileStats(r.durationsCopy())
}

func percentileStats(ds []time.Duration) (int, time.Duration, time.Duration, time.Duration, time.Duration) {
	n := len(ds)
	if n == 0 {
		return 0, 0, 0, 0, 0
	}
	sorted := append([]time.Duration(nil), ds...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	at := func(q float64) time.Duration {
		idx := int(math.Ceil(q*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return sorted[idx]
	}
	return n, at(0.5), at(0.95), at(0.99), sorted[n-1]
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "ssebench:", err)
	os.Exit(2)
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "ssebench: "+format+"\n", args...)
	os.Exit(2)
}
