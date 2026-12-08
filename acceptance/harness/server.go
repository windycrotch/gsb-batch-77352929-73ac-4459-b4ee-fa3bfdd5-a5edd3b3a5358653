package harness

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"sync"
	"syscall"
	"time"

	"github.com/klass-lk/ginboot/lifecycle"
)

// DefaultGrace is deliberately 4.5s rather than the 5s limit: the acceptance
// numbers must show headroom under a 5s P99 and an 8s exit budget, not sit on
// the edge of them.
const DefaultGrace = 4500 * time.Millisecond

// RunServer starts the process under test. It blocks until shutdown.
func RunServer(args []string) error {
	fs := flag.NewFlagSet("server", flag.ContinueOnError)
	port := fs.Int("port", 0, "TCP port (0 picks a free one and prints it)")
	stateDir := fs.String("state-dir", "./acceptance-work/state", "directory for durable state and reports")
	grace := fs.Duration("grace", DefaultGrace, "shutdown grace window")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := os.MkdirAll(*stateDir, 0o755); err != nil {
		return fmt.Errorf("state dir: %w", err)
	}

	srv, err := newTestServer(*stateDir, *grace)
	if err != nil {
		return err
	}
	return srv.listenAndServe(*port)
}

type testServer struct {
	stateDir string
	coord    *lifecycle.Coordinator
	store    *lifecycle.FilePendingStore
	metrics  *ServerMetrics
	logger   func(string, ...any)

	// Per-task overlap guard. A second invocation while the first is active is
	// skipped and counted, never queued: a queue would turn one slow worker into
	// a stampede when it finished.
	guardMu sync.Mutex
	active  map[string]bool
	concurr map[string]int64

	// metricsMu guards the metric slices and counters the HTTP handlers read
	// while workers write them.
	metricsMu sync.Mutex
	// heapMu guards baselineHeap and drainPeak, which the sampler writes and the
	// shutdown path reads.
	heapMu sync.Mutex

	// failOnce keeps the poison-pill sidecar logic out of hot path locks.
	failMu sync.Mutex

	processor *lifecycle.BatchProcessor

	httpSrv  *http.Server
	stopOnce sync.Once
	// stopped is closed when beginStop has fully finished — report written and
	// pending files flushed. listenAndServe waits on it before returning, so the
	// process cannot exit while the drain goroutine is still recording.
	stopped chan struct{}

	startedAt time.Time

	signalAt   time.Time
	signalAtMu sync.RWMutex

	baselineHeap uint64
	drainPeak    uint64

	reportSeq int64
}

func newTestServer(stateDir string, grace time.Duration) (*testServer, error) {
	store, err := lifecycle.NewFilePendingStore(filepath.Join(stateDir, "pending"))
	if err != nil {
		return nil, err
	}
	s := &testServer{
		stateDir: stateDir,
		store:    store,
		metrics:  &ServerMetrics{MaxConcurrent: map[string]int64{}},
		logger: func(msg string, args ...any) {
			fmt.Fprintf(os.Stderr, "[harness-server] "+msg+"\n", args...)
		},
		active:  map[string]bool{},
		concurr: map[string]int64{},
		stopped: make(chan struct{}),
	}

	s.coord = lifecycle.New(
		lifecycle.WithGrace(grace),
		lifecycle.WithPendingStore(store),
		lifecycle.WithEventObserver(s.onTerminal),
	)
	// One processor is enough: the handler branches on per-record attributes.
	s.processor = lifecycle.NewBatchProcessor(s.coord, store, s.handleBatchEvent)

	for _, d := range []string{"seen", "fail", "reports"} {
		if err := os.MkdirAll(filepath.Join(stateDir, d), 0o755); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// onTerminal records signal-relative terminal offsets and outcome counts once
// draining has begun.
func (s *testServer) onTerminal(rec lifecycle.UnitRecord) {
	s.signalAtMu.RLock()
	sig := s.signalAt
	s.signalAtMu.RUnlock()

	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	if s.metrics.TerminalByOutcome == nil {
		s.metrics.TerminalByOutcome = map[string]int64{}
	}
	s.metrics.TerminalByOutcome[string(rec.Outcome)]++
	if sig.IsZero() || rec.EndedAt.IsZero() {
		return
	}
	s.metrics.TerminalOffsets = append(s.metrics.TerminalOffsets, rec.EndedAt.Sub(sig))
}

type triggerResponse struct {
	Admitted    bool   `json:"admitted"`
	Skipped     bool   `json:"skipped"`
	Rejected    bool   `json:"rejected"`
	AdmissionMs int64  `json:"admissionMs"`
	Outcome     string `json:"outcome,omitempty"`
	Detail      string `json:"detail,omitempty"`
}

func (s *testServer) listenAndServe(port int) error {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "UP"})
	})
	mux.HandleFunc("/metrics", s.handleMetrics)
	mux.HandleFunc("/trigger", s.handleTrigger)
	mux.HandleFunc("/batch", s.handleBatch)
	mux.HandleFunc("/replay", s.handleReplay)
	mux.HandleFunc("/shutdown", s.handleShutdown)

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", port))
	if err != nil {
		return err
	}
	s.httpSrv = &http.Server{Handler: mux}
	addr := ln.Addr().String()
	// The orchestrator discovers the chosen port through this fixed-prefix
	// line, so it never has to guess.
	fmt.Printf("LISTENING %s\n", addr)

	// Redeliver anything the previous life left unfinished before serving.
	s.startedAt = time.Now()
	go s.startupReplay()
	go s.sampleHeap()

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		s.logger("signal %s received", sig.String())
		s.beginStop()
	}()

	serveErr := make(chan error, 1)
	go func() {
		err := s.httpSrv.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		serveErr <- err
	}()

	serveReturned := <-serveErr
	// Serve stops as soon as the listener shuts down, but the drain keeps
	// running in beginStop. Wait for it so the report and pending state are
	// durably written before the process disappears.
	select {
	case <-s.stopped:
	case <-time.After(lifecycle.ExitBudget + 2*time.Second):
		s.logger("drain did not finish within the exit budget")
	}
	return serveReturned
}

func (s *testServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	s.metricsMu.Lock()
	defer s.metricsMu.Unlock()
	s.metrics.Finalize()
	writeJSON(w, http.StatusOK, s.metrics)
}

func (s *testServer) handleTrigger(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	if name == "" {
		name = "default"
	}
	work := parseDurationParam(r, "work", 10*time.Millisecond)
	entry := time.Now()

	resp := triggerResponse{}

	// Overlap guard first: the same task name must never run twice in parallel.
	s.guardMu.Lock()
	if s.active[name] {
		s.metricsMu.Lock()
		s.metrics.OverlapSkipped++
		s.metricsMu.Unlock()
		s.guardMu.Unlock()
		resp.Skipped = true
		writeJSON(w, http.StatusOK, resp)
		return
	}
	s.active[name] = true
	s.guardMu.Unlock()
	defer func() {
		s.guardMu.Lock()
		s.active[name] = false
		s.guardMu.Unlock()
	}()

	s.guardMu.Lock()
	s.concurr[name]++
	current := s.concurr[name]
	s.guardMu.Unlock()

	s.metricsMu.Lock()
	if current > s.metrics.MaxConcurrent[name] {
		s.metrics.MaxConcurrent[name] = current
	}
	s.metricsMu.Unlock()

	defer func() {
		s.guardMu.Lock()
		s.concurr[name]--
		s.guardMu.Unlock()
	}()

	rec := lifecycle.Supervise(r.Context(), s.coord, "worker", name,
		func(ctx context.Context) error {
			// Admission latency ends where execution begins.
			s.metricsMu.Lock()
			s.metrics.AdmissionLatencies = append(s.metrics.AdmissionLatencies,
				time.Since(entry))
			s.metrics.OverlapRuns++
			s.metricsMu.Unlock()
			if r.URL.Query().Get("ignoreCancel") == "true" {
				// Uncooperative work: keeps writing past the grace. This is the
				// case the incomplete outcome exists for — the coordinator must
				// fix the outcome itself rather than trust this worker to notice.
				time.Sleep(work)
				return nil
			}
			select {
			case <-time.After(work):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})

	resp.AdmissionMs = time.Since(entry).Milliseconds()
	if rec.Outcome == lifecycle.OutcomeRejected {
		resp.Rejected = true
	} else {
		resp.Admitted = true
	}
	resp.Outcome = string(rec.Outcome)
	resp.Detail = rec.Detail
	writeJSON(w, http.StatusOK, resp)
}

type batchRequest struct {
	Events []struct {
		ID         string            `json:"id"`
		Body       json.RawMessage   `json:"body"`
		Attributes map[string]string `json:"attributes"`
	} `json:"events"`
}

type batchResponse struct {
	Outcome        string            `json:"outcome"`
	Rejected       bool              `json:"rejected"`
	FailedIDs      []string          `json:"failedIds"`
	RecordOutcomes map[string]string `json:"recordOutcomes"`
}

func (s *testServer) handleBatch(w http.ResponseWriter, r *http.Request) {
	consumer := r.URL.Query().Get("consumer")
	if consumer == "" {
		consumer = "default"
	}
	work := parseDurationParam(r, "work", 5*time.Millisecond)

	var req batchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	events := make([]lifecycle.Event, 0, len(req.Events))
	for _, e := range req.Events {
		attrs := map[string]string{"work": work.String(), "consumer": consumer}
		if r.URL.Query().Get("ignoreCancel") == "true" {
			attrs["ignoreCancel"] = "true"
		}
		for k, v := range e.Attributes {
			attrs[k] = v
		}
		events = append(events, lifecycle.Event{
			ID:         e.ID,
			Body:       e.Body,
			Attributes: attrs,
		})
	}

	result := s.processor.DispatchBatch(r.Context(), consumer, events)
	s.metricsMu.Lock()
	switch result.Unit.Outcome {
	case lifecycle.OutcomeRejected:
		s.metrics.RejectedBatches++
	default:
		s.metrics.AcceptedBatches++
	}
	s.metricsMu.Unlock()

	outcomes := make(map[string]string, len(result.Outcomes))
	for _, o := range result.Outcomes {
		outcomes[o.ID] = string(o.Outcome)
	}
	writeJSON(w, http.StatusOK, batchResponse{
		Outcome:        string(result.Unit.Outcome),
		Rejected:       result.Unit.Outcome == lifecycle.OutcomeRejected,
		FailedIDs:      result.FailedIDs(),
		RecordOutcomes: outcomes,
	})
}

// handleBatchEvent is the record-level handler. It provides two cross-process
// semantics the acceptance checks need:
//
//   - idempotency: a seen event id is a no-op success, so replays never
//     duplicate work;
//   - fail-once: an event whose body carries "failOnce":true fails exactly
//     once, leaving a sidecar the restarted process finds, then succeeds.
func (s *testServer) handleBatchEvent(ctx context.Context, ev lifecycle.Event) error {
	work := 5 * time.Millisecond
	if d, err := time.ParseDuration(ev.Attributes["work"]); err == nil {
		work = d
	}

	var body struct {
		FailOnce bool `json:"failOnce"`
	}
	_ = json.Unmarshal(ev.Body, &body)

	seenPath := filepath.Join(s.stateDir, "seen", sanitize(ev.ID))
	failPath := filepath.Join(s.stateDir, "fail", sanitize(ev.ID))

	s.failMu.Lock()
	alreadyFailed := fileExists(failPath)
	alreadySeen := fileExists(seenPath)
	s.failMu.Unlock()

	if body.FailOnce && !alreadyFailed {
		if err := os.WriteFile(failPath, []byte(time.Now().Format(time.RFC3339Nano)), 0o644); err != nil {
			return err
		}
		return fmt.Errorf("injected first-attempt failure for %s", ev.ID)
	}
	if body.FailOnce && alreadyFailed {
		_ = os.Remove(failPath)
	}

	// Simulated downstream work; cooperative with the grace context unless the
	// caller asked to model an uncooperative handler.
	ignoreCancel := ev.Attributes["ignoreCancel"] == "true"
	select {
	case <-time.After(work):
	case <-ctx.Done():
		if !ignoreCancel {
			return ctx.Err()
		}
		// Uncooperative: wait out the full work duration anyway, proving the
		// coordinator marks the unit incomplete without handler cooperation.
		time.Sleep(work)
	}

	if !alreadySeen {
		if err := os.WriteFile(seenPath, []byte(time.Now().Format(time.RFC3339Nano)), 0o644); err != nil {
			return err
		}
	}
	return nil
}

func (s *testServer) handleReplay(w http.ResponseWriter, r *http.Request) {
	report := s.runReplay(r.Context())
	writeJSON(w, http.StatusOK, report)
}

func (s *testServer) startupReplay() {
	// Consumers used by the harness; replaying an empty/absent file is a no-op.
	for _, consumer := range []string{"default", "poison", "drain"} {
		if _, err := s.processor.RedeliverAll(context.Background(), consumer); err != nil {
			s.logger("startup replay for %s: %v", consumer, err)
		}
	}
}

func (s *testServer) runReplay(ctx context.Context) map[string][]string {
	out := map[string][]string{}
	for _, consumer := range []string{"default", "poison", "drain"} {
		ids, err := s.processor.RedeliverAll(ctx, consumer)
		if err != nil {
			s.logger("replay %s: %v", consumer, err)
		}
		out[consumer] = ids
	}
	return out
}

func (s *testServer) handleShutdown(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusAccepted, map[string]string{"status": "shutting down"})
	// Begin immediately once the response is written. A delay here is a window
	// in which new work is still admitted, which the drain scenario must not
	// have. The gate closes before the listener stops accepting.
	go s.beginStop()
}

// beginStop runs the coordinated shutdown exactly once however it was
// triggered (HTTP endpoint or OS signal), then writes the report and exits the
// serving loop.
func (s *testServer) beginStop() {
	s.stopOnce.Do(func() {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger("beginStop panicked: %v", rec)
			}
		}()
		s.logger("beginStop: closing the gate")
		s.signalAtMu.Lock()
		s.signalAt = time.Now()
		s.signalAtMu.Unlock()

		grace := s.coord.Snapshot().Grace
		// The gate closes first. The listener stays up for a short rejection
		// window so traffic that arrives in this interval reaches the app and is
		// refused there — counted and redeliverable — instead of dying at a
		// closed socket. This mirrors a rolling deploy where the load balancer
		// has not yet removed the instance when its shutdown begins.
		s.coord.BeginShutdown()

		rejectionWindow := 400 * time.Millisecond
		if rejectionWindow > grace/4 {
			rejectionWindow = grace / 4
		}
		go func() {
			time.Sleep(rejectionWindow)
			shutdownCtx, cancel := context.WithTimeout(context.Background(), lifecycle.ExitBudget)
			defer cancel()
			_ = s.httpSrv.Shutdown(shutdownCtx)
		}()

		drained := s.coord.WaitForTerminal(grace + 500*time.Millisecond)
		snap := s.coord.Snapshot()

		s.heapMu.Lock()
		baseline := s.baselineHeap
		peak := s.drainPeak
		s.heapMu.Unlock()

		s.metricsMu.Lock()
		// Drain-relative memory: peak HeapAlloc while the gate was closed minus
		// the pre-drain baseline.
		var drainSamples []uint64
		for _, sample := range s.metrics.HeapSamples {
			if sample.InDrain {
				drainSamples = append(drainSamples, sample.Bytes)
			}
		}
		for _, b := range drainSamples {
			if b > peak {
				peak = b
			}
		}
		if peak > baseline {
			s.metrics.HeapGrowthDrain = peak - baseline
		}
		s.metrics.HeapBytesBaseline = baseline
		s.metrics.HeapBytesPeak = peak
		s.metrics.Shutdown = &ShutdownMetrics{
			SignalAt:      s.signalAt,
			ExitAt:        time.Now(),
			TotalDuration: time.Since(s.signalAt),
			Rejected:      snap.Rejected,
			ByOutcome:     stringifyOutcomes(snap.ByOutcome),
			TimedOut:      !drained,
		}
		s.metrics.Finalize()
		s.metricsMu.Unlock()

		if err := s.writeReport(); err != nil {
			s.logger("writing report: %v", err)
		}
		if err := s.store.Close(); err != nil {
			s.logger("closing pending store: %v", err)
		}
		s.logger("beginStop complete")
		close(s.stopped)
	})
}

func (s *testServer) writeReport() error {
	s.reportSeq++
	path := filepath.Join(s.stateDir, "reports",
		fmt.Sprintf("shutdown-%03d.json", s.reportSeq))
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	// The single caller (beginStop) already holds metricsMu; locking again
	// here would self-deadlock and silently abort the whole drain.
	return enc.Encode(s.metrics)
}

// sampleHeap records HeapAlloc on a fixed ticker. The median of pre-drain
// samples is the baseline; post-drain samples establish the drain peak.
func (s *testServer) sampleHeap() {
	var pre []uint64
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for range ticker.C {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		inDrain := s.coord.ShuttingDown()
		s.metricsMu.Lock()
		s.metrics.HeapSamples = append(s.metrics.HeapSamples, HeapSample{
			At:      time.Since(s.startedAt),
			Bytes:   ms.HeapAlloc,
			InDrain: inDrain,
		})
		s.metricsMu.Unlock()
		if inDrain {
			s.heapMu.Lock()
			if ms.HeapAlloc > s.drainPeak {
				s.drainPeak = ms.HeapAlloc
			}
			s.heapMu.Unlock()
		} else {
			pre = append(pre, ms.HeapAlloc)
			s.heapMu.Lock()
			s.baselineHeap = medianBytes(pre)
			s.heapMu.Unlock()
		}
	}
}

func medianBytes(values []uint64) uint64 {
	if len(values) == 0 {
		return 0
	}
	cp := append([]uint64(nil), values...)
	for i := 0; i < len(cp); i++ {
		for j := i + 1; j < len(cp); j++ {
			if cp[j] < cp[i] {
				cp[i], cp[j] = cp[j], cp[i]
			}
		}
	}
	return cp[len(cp)/2]
}

func stringifyOutcomes(in map[lifecycle.Outcome]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[string(k)] = v
	}
	return out
}

func parseDurationParam(r *http.Request, key string, fallback time.Duration) time.Duration {
	raw := r.URL.Query().Get(key)
	if raw == "" {
		return fallback
	}
	if d, err := time.ParseDuration(raw); err == nil {
		return d
	}
	return fallback
}

func fileExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func sanitize(id string) string {
	out := make([]byte, 0, len(id))
	for i := 0; i < len(id); i++ {
		c := id[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-' || c == '_':
			out = append(out, c)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
