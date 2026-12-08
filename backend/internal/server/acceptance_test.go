// SPDX-License-Identifier: MIT

package server

// End-to-end acceptance checks for the realtime event-stream link, mapped to
// the task's A1..A8 contract. Every subscriber is a genuine HTTP client over
// a real TCP listener (never an httptest recorder or an in-process channel
// double), and the load check drives 50 concurrent streams against 20 state
// changes a second while recording the server-side push cost.
//
// Run only these:
//
//	cd backend && go test ./internal/server/ -run 'TestAcceptance' -v -race
//
// The A8 duration can be stretched with HEAPLEACH_ACCEPTANCE_LOAD_SECONDS.
// The standalone repeated load/memory harness is cmd/ssebench.

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/JohanLindvall/HeapLeach/internal/config"
	"github.com/JohanLindvall/HeapLeach/internal/download"
	"github.com/JohanLindvall/HeapLeach/internal/extractor"
	"github.com/JohanLindvall/HeapLeach/internal/httpx"
	"github.com/JohanLindvall/HeapLeach/internal/logstore"
	"github.com/JohanLindvall/HeapLeach/internal/webui"
)

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

type acceptHarness struct {
	t         *testing.T
	cfg       *config.Config
	mgr       *download.Manager
	api       *Server
	httpSrv   *http.Server
	ln        net.Listener
	baseURL   string
	apiClient *http.Client

	closeOnce sync.Once
}

func newAcceptHarness(t *testing.T) *acceptHarness {
	t.Helper()

	dir := t.TempDir()
	cfg := &config.Config{
		DownloadDir:    dir,
		StateFile:      filepath.Join(dir, "queue.zst"),
		Concurrency:    4,
		MaxConcurrency: config.DefaultMaxConcurrency,
		Streams:        1,
		UserAgent:      config.DefaultUserAgent,
		Language:       config.DefaultLanguage,
		GofileSecret:   config.FallbackGofileSecret,
		MaxRetries:     0,
		Timeout:        10 * time.Second,
		Version:        "acceptance-test",
		ProxyDB:        filepath.Join(dir, "proxies.db"),
		ProxyEndpoints: []string{"direct"},
	}
	log := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
	client := httpx.New(cfg.UserAgent, cfg.AcceptLanguage(), cfg.MaxRetries, cfg.Timeout)
	history := logstore.New()

	mgr := download.New(cfg, extractor.NewRegistry(cfg, client), client, log)
	mgr.Start()

	assets, err := webui.FS()
	if err != nil {
		t.Fatal(err)
	}
	api := New(cfg, mgr, log, assets, history)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	httpSrv := &http.Server{
		Handler:           api.Handler(),
		BaseContext:       api.BaseContext(),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() { _ = httpSrv.Serve(ln) }()

	h := &acceptHarness{
		t:         t,
		cfg:       cfg,
		mgr:       mgr,
		api:       api,
		httpSrv:   httpSrv,
		ln:        ln,
		baseURL:   "http://" + ln.Addr().String(),
		apiClient: &http.Client{Timeout: 15 * time.Second},
	}
	t.Cleanup(h.cleanup)
	return h
}

func (h *acceptHarness) cleanup() {
	h.closeOnce.Do(func() {
		_ = h.httpSrv.Close()
		h.mgr.Close()
	})
}

func (h *acceptHarness) addJob(rawURL string) string {
	h.t.Helper()
	body, _ := json.Marshal(map[string]string{"urls": rawURL})
	resp, err := h.apiClient.Post(h.baseURL+"/api/downloads", "application/json", bytes.NewReader(body))
	if err != nil {
		h.t.Fatalf("POST /api/downloads: %v", err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusOK {
		h.t.Fatalf("add job %s: status %d body %s", rawURL, resp.StatusCode, raw)
	}
	var got addResponse
	if err := json.Unmarshal(raw, &got); err != nil {
		h.t.Fatalf("decode add response: %v (%s)", err, raw)
	}
	if len(got.Accepted) != 1 {
		h.t.Fatalf("add job %s: accepted=%d rejected=%+v body=%s", rawURL, len(got.Accepted), got.Rejected, raw)
	}
	return got.Accepted[0].ID
}

func (h *acceptHarness) state() download.Snapshot {
	h.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, h.baseURL+"/api/state", nil)
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := h.apiClient.Do(req)
	if err != nil {
		h.t.Fatalf("GET /api/state: %v", err)
	}
	defer resp.Body.Close()
	var snap download.Snapshot
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		h.t.Fatalf("decode state: %v", err)
	}
	return snap
}

// jobView returns the named job from an in-process snapshot.
func (h *acceptHarness) jobView(jobID string) (download.JobView, bool) {
	for _, j := range h.mgr.Snapshot().Jobs {
		if j.ID == jobID {
			return j, true
		}
	}
	return download.JobView{}, false
}

func (h *acceptHarness) waitJobStatus(jobID string, want download.Status, timeout time.Duration) download.JobView {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	var last download.JobView
	for time.Now().Before(deadline) {
		j, ok := h.jobView(jobID)
		if ok {
			last = j
			if j.Status == want {
				return j
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	h.t.Fatalf("job %s never reached status %s (last=%+v)", jobID, want, last)
	return last
}

func (h *acceptHarness) waitStreams(want int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if h.api.streams.Load() == want {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return h.api.streams.Load() == want
}

func (h *acceptHarness) waitIdle(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if idle, _ := h.api.Idle(); idle {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	idle, since := h.api.Idle()
	h.t.Logf("Idle() = %v for %s, streams=%d busy=%v", idle, since, h.api.streams.Load(), h.mgr.Busy())
	return false
}

func (h *acceptHarness) healthStatus() int {
	resp, err := h.apiClient.Get(h.baseURL + "/api/health")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode
}

func (h *acceptHarness) waitHealth(status int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := h.healthStatus(); got == status {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

// ---------------------------------------------------------------------------
// Real SSE client
// ---------------------------------------------------------------------------

type sseClient struct {
	t      *testing.T
	resp   *http.Response
	reader *bufio.Reader

	mu     sync.Mutex
	frames [][]byte
	notify chan struct{}

	endCh   chan struct{}
	endAt   atomic.Int64
	endErr  error
	closeMu sync.Once
}

func openSSEClient(t *testing.T, baseURL string) *sseClient {
	t.Helper()
	req, err := http.NewRequest(http.MethodGet, baseURL+"/api/events", nil)
	if err != nil {
		t.Fatal(err)
	}
	// Plain framing for deterministic parsing; the gzip variant is covered by
	// the existing server tests and by the browser-facing path.
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open /api/events: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		t.Fatalf("/api/events status = %d: %s", resp.StatusCode, body)
	}
	c := &sseClient{
		t:      t,
		resp:   resp,
		reader: bufio.NewReader(resp.Body),
		notify: make(chan struct{}, 1),
		endCh:  make(chan struct{}),
	}
	t.Cleanup(c.close)
	go c.readLoop()
	return c
}

func (c *sseClient) readLoop() {
	defer close(c.endCh)
	defer c.endAt.Store(time.Now().UnixNano())

	var data []byte
	flush := func() {
		if data == nil {
			return
		}
		payload := append([]byte(nil), data...)
		c.mu.Lock()
		c.frames = append(c.frames, payload)
		c.mu.Unlock()
		select {
		case c.notify <- struct{}{}:
		default:
		}
		data = nil
	}

	for {
		line, err := c.reader.ReadBytes('\n')
		if err != nil {
			c.endErr = err
			return
		}
		line = bytes.TrimSuffix(line, []byte{'\n'})
		line = bytes.TrimSuffix(line, []byte{'\r'})
		if len(line) == 0 {
			flush()
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			p := bytes.TrimPrefix(line, []byte("data:"))
			p = bytes.TrimPrefix(p, []byte(" "))
			data = append(data, p...)
		}
		// SSE comments (heartbeats) and other fields are ignored.
	}
}

func (c *sseClient) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.frames)
}

func (c *sseClient) frame(i int) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.frames[i]
}

func (c *sseClient) waitCount(want int, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if c.count() >= want {
			return true
		}
		select {
		case <-c.notify:
		case <-time.After(20 * time.Millisecond):
		}
	}
	return c.count() >= want
}

func (c *sseClient) close() {
	c.closeMu.Do(func() { _ = c.resp.Body.Close() })
}

func (c *sseClient) waitEnd(timeout time.Duration) bool {
	select {
	case <-c.endCh:
		return true
	case <-time.After(timeout):
		return false
	}
}

func (c *sseClient) endedAt() time.Time { return time.Unix(0, c.endAt.Load()) }

// decodeSnapshot parses one data frame into the wire snapshot.
func decodeSnapshot(t *testing.T, payload []byte) download.Snapshot {
	t.Helper()
	var snap download.Snapshot
	if err := json.Unmarshal(payload, &snap); err != nil {
		t.Fatalf("decode SSE frame: %v\npayload head: %s", err, string(payload[:minInt(len(payload), 200)]))
	}
	return snap
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ---------------------------------------------------------------------------
// Fake origin for deterministic, real downloads over loopback HTTP
// ---------------------------------------------------------------------------

type fakeOrigin struct {
	server *httptest.Server
}

func startFakeOrigin(t *testing.T) *fakeOrigin {
	t.Helper()
	mux := http.NewServeMux()

	// Fast files: a fixed 128 KiB body each, named per path.
	mux.HandleFunc("/fast/", func(w http.ResponseWriter, r *http.Request) {
		name := strings.TrimPrefix(r.URL.Path, "/fast/")
		body := bytes.Repeat([]byte{0x5A}, 128<<10)
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
		_, _ = w.Write(body)
	})

	// Slow file: drips 32 KiB every 50ms (~640 KiB/s) for 4 MiB, and stops
	// promptly when the client (manager shutdown) cancels.
	const slowSize = 4 << 20
	mux.HandleFunc("/slow/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Length", strconv.Itoa(slowSize))
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		chunk := make([]byte, 32<<10)
		for written := 0; written < slowSize; written += len(chunk) {
			select {
			case <-r.Context().Done():
				return
			default:
			}
			if _, err := w.Write(chunk); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			time.Sleep(50 * time.Millisecond)
		}
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &fakeOrigin{server: srv}
}

func (o *fakeOrigin) url(path string) string { return o.server.URL + path }

// rawEventStream opens a TCP connection and reads only the HTTP response
// headers, leaving the event body unread: a genuinely stuck/slow reader at the
// socket layer.
type rawEventStream struct {
	conn net.Conn
}

func openRawEventStream(t *testing.T, baseURL string) *rawEventStream {
	t.Helper()
	host := strings.TrimPrefix(baseURL, "http://")
	conn, err := net.DialTimeout("tcp", host, 5*time.Second)
	if err != nil {
		t.Fatalf("dial raw stream: %v", err)
	}
	// Keep the client receive buffer small so an unread body applies
	// back-pressure to the server within a frame or two.
	if tcp, ok := conn.(*net.TCPConn); ok {
		_ = tcp.SetReadBuffer(4 << 10)
	}
	req := "GET /api/events HTTP/1.1\r\nHost: " + host + "\r\nAccept-Encoding: identity\r\nConnection: keep-alive\r\n\r\n"
	if _, err := conn.Write([]byte(req)); err != nil {
		_ = conn.Close()
		t.Fatalf("write raw request: %v", err)
	}
	br := bufio.NewReader(conn)
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			_ = conn.Close()
			t.Fatalf("read raw headers: %v", err)
		}
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	return &rawEventStream{conn: conn}
}

func (r *rawEventStream) close() { _ = r.conn.Close() }

// ---------------------------------------------------------------------------
// Settings change driver: 20 state changes a second through the real API,
// which reaches the broadcaster through the manager's nudge path.
// ---------------------------------------------------------------------------

type settingsDriver struct {
	baseURL string
	rate    int
	client  *http.Client

	stopCh  chan struct{}
	doneCh  chan struct{}
	changes atomic.Int64
	errs    atomic.Int64
}

func startSettingsDriver(baseURL string, ratePerSec int) *settingsDriver {
	d := &settingsDriver{
		baseURL: baseURL,
		rate:    ratePerSec,
		client:  &http.Client{Timeout: 5 * time.Second},
		stopCh:  make(chan struct{}),
		doneCh:  make(chan struct{}),
	}
	go d.run()
	return d
}

func (d *settingsDriver) run() {
	defer close(d.doneCh)
	interval := time.Second / time.Duration(d.rate)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	i := 0
	for {
		select {
		case <-d.stopCh:
			return
		case <-ticker.C:
			// Alternate two real values so every call changes state and
			// marks the manager dirty.
			limit := int64(1_000_000 + (i%2)*1_000_000)
			body, _ := json.Marshal(map[string]int64{"speedLimit": limit})
			resp, err := d.client.Post(d.baseURL+"/api/settings", "application/json", bytes.NewReader(body))
			if err != nil {
				d.errs.Add(1)
				i++
				continue
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				d.errs.Add(1)
			}
			d.changes.Add(1)
			i++
		}
	}
}

func (d *settingsDriver) stop() {
	close(d.stopCh)
	<-d.doneCh
}

// ---------------------------------------------------------------------------
// Push latency recorder
// ---------------------------------------------------------------------------

type pushRecorder struct {
	mu        sync.Mutex
	durations []time.Duration
}

func (p *pushRecorder) record(d time.Duration) {
	p.mu.Lock()
	p.durations = append(p.durations, d)
	p.mu.Unlock()
}

func (p *pushRecorder) reset() {
	p.mu.Lock()
	p.durations = p.durations[:0]
	p.mu.Unlock()
}

func (p *pushRecorder) stats() (n int, p50, p95, p99, max time.Duration) {
	p.mu.Lock()
	ds := append([]time.Duration(nil), p.durations...)
	p.mu.Unlock()
	n = len(ds)
	if n == 0 {
		return 0, 0, 0, 0, 0
	}
	sort.Slice(ds, func(i, j int) bool { return ds[i] < ds[j] })
	at := func(q float64) time.Duration {
		idx := int(math.Ceil(q*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return ds[idx]
	}
	return n, at(0.50), at(0.95), at(0.99), ds[n-1]
}

// ---------------------------------------------------------------------------
// A1: reconnect immediately receives a complete snapshot matching the server
// ---------------------------------------------------------------------------

func TestAcceptanceA1_ReconnectSnapshotIsCompleteAndConsistent(t *testing.T) {
	h := newAcceptHarness(t)
	origin := startFakeOrigin(t)

	idA := h.addJob(origin.url("/fast/synthetic-alpha.bin"))
	idB := h.addJob(origin.url("/fast/synthetic-beta.bin"))
	h.waitJobStatus(idA, download.StatusDone, 20*time.Second)
	h.waitJobStatus(idB, download.StatusDone, 20*time.Second)

	// First connection: its first frame is the complete initial snapshot.
	c1 := openSSEClient(t, h.baseURL)
	f0 := c1.waitCount(1, 3*time.Second)
	if !f0 {
		t.Fatal("first stream received no initial frame")
	}
	initial := decodeSnapshot(t, c1.frame(0))
	for _, j := range initial.Jobs {
		if j.Patch {
			t.Fatal("the initial frame must be a complete snapshot, but a job carried patch=true")
		}
	}
	if len(initial.Jobs) != 2 {
		t.Fatalf("initial snapshot has %d jobs, want 2", len(initial.Jobs))
	}

	// Simulate a dropped connection: close the tab/stream.
	c1.close()
	if !c1.waitEnd(2 * time.Second) {
		t.Fatal("the closed stream did not end")
	}
	if !h.waitStreams(0, 2*time.Second) {
		t.Fatalf("stream count after disconnect = %d, want 0", h.api.streams.Load())
	}

	// Server state moved while the client was away: a third committed job.
	idC := h.addJob(origin.url("/fast/synthetic-gamma.bin"))
	h.waitJobStatus(idC, download.StatusDone, 20*time.Second)

	want := h.state()

	// Reconnect: the very first frame must be a full snapshot equal to the
	// server's current state — same jobs, same rows, same statuses.
	c2 := openSSEClient(t, h.baseURL)
	if !c2.waitCount(1, 3*time.Second) {
		t.Fatal("reconnected stream received no initial frame")
	}
	got := decodeSnapshot(t, c2.frame(0))
	for _, j := range got.Jobs {
		if j.Patch {
			t.Fatal("the reconnect first frame must be complete, not a patch")
		}
	}
	assertSnapshotEqual(t, got, want)

	// The reconnect frame must not duplicate or lose rows: unique ids and an
	// exact id set match with the server state.
	gotJobs := map[string]map[string]download.Status{}
	for _, j := range got.Jobs {
		if _, dup := gotJobs[j.ID]; dup {
			t.Fatalf("duplicate job row in reconnect snapshot: %s", j.ID)
		}
		rows := map[string]download.Status{}
		for _, it := range j.Items {
			if _, dup := rows[it.ID]; dup {
				t.Fatalf("duplicate item row %s in job %s", it.ID, j.ID)
			}
			rows[it.ID] = it.Status
		}
		gotJobs[j.ID] = rows
	}
	wantJobs := map[string]map[string]download.Status{}
	for _, j := range want.Jobs {
		rows := map[string]download.Status{}
		for _, it := range j.Items {
			rows[it.ID] = it.Status
		}
		wantJobs[j.ID] = rows
	}
	if len(gotJobs) != len(wantJobs) {
		t.Fatalf("job count %d != server %d", len(gotJobs), len(wantJobs))
	}
	for id, rows := range wantJobs {
		gotRows, ok := gotJobs[id]
		if !ok {
			t.Fatalf("reconnect snapshot lost job %s", id)
		}
		if len(gotRows) != len(rows) {
			t.Fatalf("job %s row count %d != server %d", id, len(gotRows), len(rows))
		}
		for itemID, status := range rows {
			if gotRows[itemID] != status {
				t.Fatalf("job %s item %s status %s != server %s", id, itemID, gotRows[itemID], status)
			}
		}
	}
}

// assertSnapshotEqual compares the parts the dashboard renders: job order
// apart from identity, counts, per-row status and progress totals.
func assertSnapshotEqual(t *testing.T, got, want download.Snapshot) {
	t.Helper()
	if len(got.Jobs) != len(want.Jobs) {
		t.Fatalf("job count = %d, want %d", len(got.Jobs), len(want.Jobs))
	}
	wantByID := map[string]download.JobView{}
	for _, j := range want.Jobs {
		wantByID[j.ID] = j
	}
	for _, gj := range got.Jobs {
		wj, ok := wantByID[gj.ID]
		if !ok {
			t.Fatalf("snapshot has unexpected job %s", gj.ID)
		}
		if gj.Status != wj.Status || gj.Total != wj.Total || gj.Done != wj.Done ||
			gj.Failed != wj.Failed || gj.Active != wj.Active || gj.Downloaded != wj.Downloaded {
			t.Fatalf("job %s aggregates differ: got status=%s total=%d done=%d failed=%d active=%d bytes=%d; want status=%s total=%d done=%d failed=%d active=%d bytes=%d",
				gj.ID, gj.Status, gj.Total, gj.Done, gj.Failed, gj.Active, gj.Downloaded,
				wj.Status, wj.Total, wj.Done, wj.Failed, wj.Active, wj.Downloaded)
		}
		if len(gj.Items) != len(wj.Items) {
			t.Fatalf("job %s items %d != %d", gj.ID, len(gj.Items), len(wj.Items))
		}
		wantItems := map[string]download.ItemView{}
		for _, it := range wj.Items {
			wantItems[it.ID] = it
		}
		for _, gi := range gj.Items {
			wi, ok := wantItems[gi.ID]
			if !ok {
				t.Fatalf("job %s has unexpected item %s", gj.ID, gi.ID)
			}
			if gi.Status != wi.Status || gi.Downloaded != wi.Downloaded || gi.Size != wi.Size {
				t.Fatalf("job %s item %s differs: got status=%s bytes=%d size=%d; want status=%s bytes=%d size=%d",
					gj.ID, gi.ID, gi.Status, gi.Downloaded, gi.Size, wi.Status, wi.Downloaded, wi.Size)
			}
		}
	}
}

// ---------------------------------------------------------------------------
// A2: a stream opened after the manager closed ends immediately
// ---------------------------------------------------------------------------

func TestAcceptanceA2_StreamAfterCloseEndsAtOnce(t *testing.T) {
	h := newAcceptHarness(t)
	h.mgr.Close() // the server side between two connections is gone

	c := openSSEClient(t, h.baseURL)
	if c.waitCount(1, 500*time.Millisecond) {
		t.Fatal("a closed manager must not deliver any frame to a new connection")
	}
	if !c.waitEnd(2 * time.Second) {
		t.Fatal("a new event stream after manager close hung instead of ending")
	}
}

// ---------------------------------------------------------------------------
// A3: one subscriber leaving (or failing) does not affect the others
// ---------------------------------------------------------------------------

func TestAcceptanceA3_OneSubscriberLeavingDoesNotAffectOthers(t *testing.T) {
	h := newAcceptHarness(t)

	c1 := openSSEClient(t, h.baseURL)
	c2 := openSSEClient(t, h.baseURL)
	c3 := openSSEClient(t, h.baseURL)
	for i, c := range []*sseClient{c1, c2, c3} {
		if !c.waitCount(1, 3*time.Second) {
			t.Fatalf("subscriber %d got no initial frame", i+1)
		}
	}

	driver := startSettingsDriver(h.baseURL, 15)
	defer driver.stop()

	// Let updates flow to all three before the victim leaves.
	if !c2.waitCount(3, 4*time.Second) || !c3.waitCount(3, 4*time.Second) {
		t.Fatal("remaining subscribers did not receive updates before the disconnect")
	}

	before2, before3 := c2.count(), c3.count()

	// Close one tab; its server-side handler and subscription must go away.
	c1.close()
	if !c1.waitEnd(2 * time.Second) {
		t.Fatal("the closed subscriber's stream did not end")
	}
	if !h.waitStreams(2, 2*time.Second) {
		t.Fatalf("stream count after one leave = %d, want 2", h.api.streams.Load())
	}

	// The other two keep receiving every push.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if c2.count() > before2+2 && c3.count() > before3+2 {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if c2.count() <= before2+1 {
		t.Errorf("surviving subscriber 2 stopped receiving after another left: %d -> %d", before2, c2.count())
	}
	if c3.count() <= before3+1 {
		t.Errorf("surviving subscriber 3 stopped receiving after another left: %d -> %d", before3, c3.count())
	}

	// Every frame the survivors got is a parseable snapshot (patches merge
	// fine; the stream itself never errors).
	for i := 1; i < c2.count(); i++ {
		decodeSnapshot(t, c2.frame(i))
	}
}

// ---------------------------------------------------------------------------
// A4: a slow/stuck subscriber neither blocks the others nor the downloads
// ---------------------------------------------------------------------------

func TestAcceptanceA4_SlowSubscriberIsolatesAndDownloadKeepsMoving(t *testing.T) {
	h := newAcceptHarness(t)
	origin := startFakeOrigin(t)

	jobID := h.addJob(origin.url("/slow/synthetic-slow.bin"))
	running := h.waitJobStatus(jobID, download.StatusRunning, 20*time.Second)
	if len(running.Items) != 1 {
		t.Fatalf("slow job has %d items, want 1", len(running.Items))
	}

	healthy := make([]*sseClient, 4)
	for i := range healthy {
		healthy[i] = openSSEClient(t, h.baseURL)
	}
	for i, c := range healthy {
		if !c.waitCount(1, 3*time.Second) {
			t.Fatalf("healthy subscriber %d got no initial frame", i+1)
		}
	}

	// A reader that never drains the event body (small receive buffer so
	// back-pressure builds quickly), plus a frame driver to keep pushes coming.
	stuck := openRawEventStream(t, h.baseURL)
	t.Cleanup(stuck.close)

	driver := startSettingsDriver(h.baseURL, 20)
	defer driver.stop()

	// The download's byte counter must keep advancing despite the stuck reader.
	first := h.waitJobStatus(jobID, download.StatusRunning, 5*time.Second).Items[0].Downloaded
	time.Sleep(2 * time.Second)
	second := h.jobViewMust(t, jobID).Items[0].Downloaded
	if second <= first {
		t.Fatalf("download stalled while a slow subscriber was attached: bytes %d -> %d", first, second)
	}

	// Healthy subscribers keep accumulating frames.
	before := make([]int, len(healthy))
	for i, c := range healthy {
		before[i] = c.count()
	}
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		grown := 0
		for i, c := range healthy {
			if c.count() >= before[i]+3 {
				grown++
			}
		}
		if grown == len(healthy) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	for i, c := range healthy {
		if c.count() < before[i]+2 {
			t.Errorf("healthy subscriber %d starved by slow reader: frames %d -> %d", i+1, before[i], c.count())
		}
	}

	// Closing the stuck connection releases its handler; the hub stays up.
	stuck.close()
}

func (h *acceptHarness) jobViewMust(t *testing.T, jobID string) download.JobView {
	t.Helper()
	j, ok := h.jobView(jobID)
	if !ok {
		t.Fatalf("job %s disappeared", jobID)
	}
	return j
}

// ---------------------------------------------------------------------------
// A5: once every subscriber is gone, Idle reports nobody watching within a
// heartbeat-scale bound (the implementation decrements the count on stream
// exit, so recovery is immediate; the test pins a tight bound).
// ---------------------------------------------------------------------------

func TestAcceptanceA5_IdleRecoversWhenAllSubscribersClose(t *testing.T) {
	h := newAcceptHarness(t)

	cs := []*sseClient{openSSEClient(t, h.baseURL), openSSEClient(t, h.baseURL), openSSEClient(t, h.baseURL)}
	for _, c := range cs {
		if !c.waitCount(1, 3*time.Second) {
			t.Fatal("a stream did not deliver its initial frame")
		}
	}
	if idle, _ := h.api.Idle(); idle {
		t.Fatal("a server with three open streams reported itself idle")
	}

	// Closing one of several tabs leaves the rest watched.
	cs[0].close()
	if !h.waitStreams(2, 2*time.Second) {
		t.Fatalf("streams after one close = %d, want 2", h.api.streams.Load())
	}
	if idle, _ := h.api.Idle(); idle {
		t.Fatal("a server with two open streams reported itself idle")
	}

	// Close the rest: idle must recover promptly — well inside one heartbeat
	// (config.SSEHeartbeat = 25s), here pinned to 2s.
	cs[1].close()
	cs[2].close()
	if !h.waitStreams(0, 2*time.Second) {
		t.Fatalf("stream count did not return to zero: %d", h.api.streams.Load())
	}
	if !h.waitIdle(2 * time.Second) {
		t.Fatal("Idle() did not return to 'nobody watching' after all subscribers closed")
	}
	t.Logf("idle recovery confirmed; SSE heartbeat interval is %s", config.SSEHeartbeat)
}

// ---------------------------------------------------------------------------
// A6: shutdown flips health, ends every stream within 2s, returns within the
// 5s budget, and persists committed jobs without regression.
// ---------------------------------------------------------------------------

func TestAcceptanceA6_ShutdownConvergesAndPersistsState(t *testing.T) {
	h := newAcceptHarness(t)
	origin := startFakeOrigin(t)

	jobID := h.addJob(origin.url("/fast/synthetic-committed.bin"))
	h.waitJobStatus(jobID, download.StatusDone, 20*time.Second)

	const nStreams = 10
	cs := make([]*sseClient, nStreams)
	for i := range cs {
		cs[i] = openSSEClient(t, h.baseURL)
	}
	for i, c := range cs {
		if !c.waitCount(1, 3*time.Second) {
			t.Fatalf("stream %d missing initial frame", i+1)
		}
	}

	// The stop state begins before the drain: health must go unavailable over
	// real HTTP while the listener is still serving.
	t0 := time.Now()
	h.api.BeginShutdown()
	if !h.waitHealth(http.StatusServiceUnavailable, time.Second) {
		t.Fatalf("health did not become 503 at shutdown start (last status %d)", h.healthStatus())
	}
	if d := time.Since(t0); d > 500*time.Millisecond {
		t.Errorf("health flip took %v after BeginShutdown", d)
	}

	// Run the production coordinator (same call main makes) and time it.
	h.api.Shutdown(context.Background(), h.httpSrv)
	shutdownElapsed := time.Since(t0)
	if shutdownElapsed > config.ShutdownTotalBudget {
		t.Fatalf("shutdown sequence took %v, budget %v", shutdownElapsed, config.ShutdownTotalBudget)
	}

	// Every open stream must have ended within the stream budget (plus a small
	// scheduling grace for a loaded CI machine).
	deadline := time.Now().Add(config.ShutdownStreamBudget + time.Second)
	maxEnd := time.Duration(0)
	for i, c := range cs {
		if !c.waitEnd(time.Until(deadline)) {
			t.Fatalf("stream %d was still open after shutdown budget", i+1)
		}
		if et := c.endedAt().Sub(t0); et > maxEnd {
			maxEnd = et
		}
	}
	if maxEnd > config.ShutdownStreamBudget+500*time.Millisecond {
		t.Errorf("slowest stream ended %v after the signal; budget %v", maxEnd, config.ShutdownStreamBudget)
	}
	t.Logf("shutdown elapsed=%v; slowest stream end=%v", shutdownElapsed.Round(time.Millisecond), maxEnd.Round(time.Millisecond))

	// The committed job must be on disk in the queue file and restore with its
	// terminal status — no loss or rollback.
	if _, err := os.Stat(h.cfg.StateFile); err != nil {
		t.Fatalf("queue state file was not written on shutdown: %v", err)
	}
	restored := restoreQueueForAssertion(t, h.cfg)
	j, ok := restored[jobID]
	if !ok {
		t.Fatalf("committed job %s missing from persisted queue", jobID)
	}
	if j.Status != download.StatusDone {
		t.Errorf("persisted job status = %s, want done (state must not regress)", j.Status)
	}
}

// restoreQueueForAssertion loads the state file through a fresh Manager, the
// same path a restart uses, and returns jobID -> job view.
func restoreQueueForAssertion(t *testing.T, cfg *config.Config) map[string]download.JobView {
	t.Helper()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	client := httpx.New(cfg.UserAgent, cfg.AcceptLanguage(), 0, time.Second)
	m := download.New(cfg, extractor.NewRegistry(cfg, client), client, log)
	t.Cleanup(m.Close)
	if n, err := m.Restore(); err != nil {
		t.Fatalf("restore persisted queue: %v", err)
	} else if n < 0 {
		t.Fatalf("restore reported %d unfinished", n)
	}
	out := map[string]download.JobView{}
	for _, j := range m.Snapshot().Jobs {
		out[j.ID] = j
	}
	return out
}

// ---------------------------------------------------------------------------
// A7: repeated shutdown triggers never block or panic
// ---------------------------------------------------------------------------

func TestAcceptanceA7_RepeatedShutdownIsIdempotent(t *testing.T) {
	h := newAcceptHarness(t)
	c := openSSEClient(t, h.baseURL)
	if !c.waitCount(1, 3*time.Second) {
		t.Fatal("initial frame missing")
	}

	// Two sequential triggers, as repeated signals / deferred Close races.
	h.api.Shutdown(context.Background(), h.httpSrv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		h.api.Shutdown(context.Background(), h.httpSrv)
		h.api.BeginShutdown()
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a repeated shutdown trigger blocked")
	}
	if !c.waitEnd(2 * time.Second) {
		t.Fatal("stream did not end after shutdown")
	}

	// Concurrent triggers on a fresh server must also be safe.
	h2 := newAcceptHarness(t)
	c2 := openSSEClient(t, h2.baseURL)
	if !c2.waitCount(1, 3*time.Second) {
		t.Fatal("h2 initial frame missing")
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			h2.api.Shutdown(context.Background(), h2.httpSrv)
		}()
	}
	finished := make(chan struct{})
	go func() { wg.Wait(); close(finished) }()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("concurrent shutdown triggers did not converge")
	}
	if !c2.waitEnd(2 * time.Second) {
		t.Fatal("h2 stream did not end under concurrent shutdown")
	}
}

// ---------------------------------------------------------------------------
// A8: 50 real subscribers + 20 changes/s push latency budget
// ---------------------------------------------------------------------------

func TestAcceptanceA8_PushLatencyUnderLoad(t *testing.T) {
	if testing.Short() {
		t.Skip("load acceptance skipped in -short mode")
	}

	h := newAcceptHarness(t)
	origin := startFakeOrigin(t)

	// A modest completed queue makes every frame carry real job rows rather
	// than an empty state. These are real loopback downloads.
	const seedJobs = 24
	for i := range seedJobs {
		id := h.addJob(origin.url(fmt.Sprintf("/fast/synthetic-seed-%02d.bin", i)))
		h.waitJobStatus(id, download.StatusDone, 30*time.Second)
	}

	rec := &pushRecorder{}
	h.mgr.SetPushObserver(rec.record)

	const subscribers = 50
	clients := make([]*sseClient, subscribers)
	for i := range clients {
		clients[i] = openSSEClient(t, h.baseURL)
	}
	for i, c := range clients {
		if !c.waitCount(1, 5*time.Second) {
			t.Fatalf("subscriber %d did not receive its complete initial snapshot", i+1)
		}
	}

	runtime.GC()
	var memBefore runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	rec.reset()
	duration := loadAcceptanceDuration()
	driver := startSettingsDriver(h.baseURL, 20) // 20 state changes per second
	time.Sleep(duration)
	driver.stop()
	// Let the last coalesced frames reach the clients.
	time.Sleep(500 * time.Millisecond)

	n, p50, p95, p99, max := rec.stats()
	if n < 20 {
		t.Fatalf("only %d server push samples recorded over %s; need enough for percentiles", n, duration)
	}
	t.Logf("A8 push processing: samples=%d p50=%v p95=%v p99=%v max=%v (budgets p95<=50ms p99<=150ms)",
		n, p50, p95, p99, max)
	if p95 > 50*time.Millisecond {
		t.Errorf("push P95 = %s exceeds 50ms budget", p95)
	}
	if p99 > 150*time.Millisecond {
		t.Errorf("push P99 = %s exceeds 150ms budget", p99)
	}

	// Every one of the 50 real connections must have kept receiving frames.
	minFrames := int(^uint(0) >> 1)
	for i, c := range clients {
		got := c.count()
		if got < minFrames {
			minFrames = got
		}
		if got < 2 {
			t.Errorf("subscriber %d received only %d frame(s) total", i+1, got)
		}
	}
	t.Logf("A8 client frames: minimum across %d subscribers = %d", subscribers, minFrames)

	runtime.GC()
	var memAfter runtime.MemStats
	runtime.ReadMemStats(&memAfter)
	t.Logf("A8 in-process heap: HeapAlloc %d MiB -> %d MiB (delta %d MiB); Sys delta %d MiB. "+
		"Resident-set baseline comparison with the 64MiB budget is enforced by cmd/ssebench against a real process.",
		memBefore.HeapAlloc>>20, memAfter.HeapAlloc>>20, (memAfter.HeapAlloc-memBefore.HeapAlloc)>>20,
		(int64(memAfter.Sys)-int64(memBefore.Sys))>>20)
}

func loadAcceptanceDuration() time.Duration {
	if v := os.Getenv("HEAPLEACH_ACCEPTANCE_LOAD_SECONDS"); v != "" {
		if n, err := strconv.Atoi(v); err == nil && n > 0 {
			return time.Duration(n) * time.Second
		}
	}
	return 8 * time.Second
}
