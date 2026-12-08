package tygor

// This file contains the end-to-end lifecycle acceptance suite for SSE
// streams (acceptance checks A1–A8). It is deliberately self-contained and
// uses uniquely prefixed identifiers so it cannot collide with the broader
// stream/SSE test suite. Timing-sensitive assertions use channels and generous
// outer deadlines; the tight reclaim bound is measured around the blocking
// write so the contract (reclaim within ~2x the write timeout) is exercised
// without depending on scheduler slack.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type lcAcceptEvent struct {
	Seq int64  `json:"seq"`
	Ts  int64  `json:"ts,omitempty"`
	Pad string `json:"pad,omitempty"`
}

type lcAcceptEnvelope struct {
	Result lcAcceptEvent `json:"result"`
	Error  any           `json:"error,omitempty"`
}

type lcAcceptFrame struct {
	Comments []string
	Data     []string
}

// lcAcceptReadFrame reads one blank-line terminated SSE frame.
func lcAcceptReadFrame(r *bufio.Reader) (*lcAcceptFrame, error) {
	frame := &lcAcceptFrame{}
	sawLine := false
	for {
		line, err := r.ReadString('\n')
		if len(line) > 0 {
			sawLine = true
			trimmed := strings.TrimRight(line, "\r\n")
			switch {
			case trimmed == "":
				if len(frame.Data) > 0 || len(frame.Comments) > 0 {
					return frame, nil
				}
				// A bare leading blank line is an empty frame boundary.
				if sawLine {
					return frame, nil
				}
			case strings.HasPrefix(trimmed, ":"):
				frame.Comments = append(frame.Comments, strings.TrimPrefix(trimmed, ":"))
			case strings.HasPrefix(trimmed, "data:"):
				data := strings.TrimPrefix(trimmed, "data:")
				data = strings.TrimPrefix(data, " ")
				frame.Data = append(frame.Data, data)
			}
		}
		if err != nil {
			if errors.Is(err, io.EOF) {
				if !sawLine || (len(frame.Data) == 0 && len(frame.Comments) == 0) {
					return nil, io.EOF
				}
				return frame, nil
			}
			return nil, err
		}
	}
}

func lcAcceptParseAll(t *testing.T, r io.Reader) []*lcAcceptFrame {
	t.Helper()
	br := bufio.NewReader(r)
	var frames []*lcAcceptFrame
	for {
		f, err := lcAcceptReadFrame(br)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("parse SSE frame: %v", err)
		}
		frames = append(frames, f)
	}
	return frames
}

type lcAcceptServeOutcome struct {
	recovered any
}

// lcAcceptServeAsync runs the app handler in a goroutine and reports the
// recovered panic (nil for a normal return).
func lcAcceptServeAsync(app *App, w http.ResponseWriter, r *http.Request) <-chan lcAcceptServeOutcome {
	out := make(chan lcAcceptServeOutcome, 1)
	go func() {
		var rec any
		defer func() {
			rec = recover()
			out <- lcAcceptServeOutcome{recovered: rec}
		}()
		app.Handler().ServeHTTP(w, r)
	}()
	return out
}

func lcAcceptWait(t *testing.T, ch <-chan struct{}, timeout time.Duration, msg string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(timeout):
		t.Fatal(msg)
	}
}

// lcAcceptBlockingWriter simulates a stalled client: the first event Write
// blocks until the armed write deadline fires and then returns a timeout
// net.Error, matching a real TCP write deadline.
type lcAcceptBlockingWriter struct {
	mu       sync.Mutex
	header   http.Header
	deadline time.Time
	writes   atomic.Int32

	blockEntered chan time.Time
}

func newLcAcceptBlockingWriter() *lcAcceptBlockingWriter {
	return &lcAcceptBlockingWriter{
		header:       make(http.Header),
		blockEntered: make(chan time.Time, 1),
	}
}

func (w *lcAcceptBlockingWriter) Header() http.Header { return w.header }
func (w *lcAcceptBlockingWriter) WriteHeader(int)     {}
func (w *lcAcceptBlockingWriter) Flush()              {}

func (w *lcAcceptBlockingWriter) SetWriteDeadline(d time.Time) error {
	w.mu.Lock()
	w.deadline = d
	w.mu.Unlock()
	return nil
}

func (w *lcAcceptBlockingWriter) Write(p []byte) (int, error) {
	if w.writes.Add(1) == 1 && len(p) > 0 {
		started := time.Now()
		select {
		case w.blockEntered <- started:
		default:
		}
		w.mu.Lock()
		dl := w.deadline
		w.mu.Unlock()
		timer := time.NewTimer(time.Until(dl))
		defer timer.Stop()
		<-timer.C
		return 0, timeoutError{}
	}
	return len(p), nil
}

// TestStreamLifecycleAcceptance_A1_OrderingAndHeartbeat verifies A1/A8:
// events arrive strictly ordered with no duplicates, and heartbeat comment
// frames are distinguishable and never become data events.
func TestStreamLifecycleAcceptance_A1_OrderingAndHeartbeat(t *testing.T) {
	const n = 20
	app := NewApp(
		WithStreamWriteTimeout(5*time.Second),
		WithStreamHeartbeat(25*time.Millisecond),
	)
	app.Service("LCA").Stream("Ordered", func(ctx context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
		for i := int64(1); i <= n; i++ {
			if err := sw.Send(lcAcceptEvent{Seq: i}); err != nil {
				return err
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(15 * time.Millisecond):
			}
		}
		return nil
	})
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()

	resp, err := http.Post(srv.URL+"/LCA/Ordered", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("POST: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}

	var seqs []int64
	heartbeats := 0
	for _, f := range lcAcceptParseAll(t, strings.NewReader(string(raw))) {
		if len(f.Data) == 0 {
			if len(f.Comments) > 0 {
				heartbeats++
				for _, c := range f.Comments {
					if strings.TrimSpace(c) != "heartbeat" {
						t.Fatalf("unexpected heartbeat comment %q", c)
					}
				}
			}
			continue
		}
		var env lcAcceptEnvelope
		if err := json.Unmarshal([]byte(strings.Join(f.Data, "\n")), &env); err != nil {
			t.Fatalf("invalid data frame %q: %v", f.Data, err)
		}
		if env.Error != nil {
			t.Fatalf("unexpected error event: %+v", env.Error)
		}
		seqs = append(seqs, env.Result.Seq)
	}
	if heartbeats == 0 {
		t.Fatal("expected heartbeat frames")
	}
	if len(seqs) != n {
		t.Fatalf("events = %v, want 1..%d", seqs, n)
	}
	seen := map[int64]bool{}
	for i, seq := range seqs {
		if seq != int64(i+1) {
			t.Fatalf("order broken at %d: got %d want %d (full=%v)", i, seq, i+1, seqs)
		}
		if seen[seq] {
			t.Fatalf("duplicate event seq=%d", seq)
		}
		seen[seq] = true
	}
	if !strings.Contains(string(raw), ": heartbeat") {
		t.Fatal("raw stream missing heartbeat marker")
	}
}

// TestStreamLifecycleAcceptance_A2_SlowClientReclaimBound verifies A2: after a
// stalled write exceeds the configured timeout the request fails and releases
// its producer within roughly 2x the write timeout.
func TestStreamLifecycleAcceptance_A2_SlowClientReclaimBound(t *testing.T) {
	const writeTimeout = 200 * time.Millisecond
	w := newLcAcceptBlockingWriter()
	released := make(chan struct{})
	var releaseOnce sync.Once
	var sendErr atomic.Pointer[error]

	app := NewApp(WithStreamWriteTimeout(writeTimeout), WithStreamHeartbeat(0))
	app.Service("LCA").Stream("Slow", func(_ context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
		defer releaseOnce.Do(func() { close(released) })
		err := sw.Send(lcAcceptEvent{Seq: 1})
		sendErr.Store(&err)
		return err
	})

	req := httptest.NewRequest(http.MethodPost, "/LCA/Slow", strings.NewReader(`{}`))
	out := lcAcceptServeAsync(app, w, req)

	var blockStart time.Time
	select {
	case blockStart = <-w.blockEntered:
	case <-time.After(2 * time.Second):
		t.Fatal("blocking write never started")
	}

	select {
	case res := <-out:
		if res.recovered != http.ErrAbortHandler {
			t.Fatalf("ServeHTTP recovered %v, want http.ErrAbortHandler", res.recovered)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ServeHTTP did not terminate after write timeout")
	}
	lcAcceptWait(t, released, 2*time.Second, "producer not released after write timeout")

	elapsed := time.Since(blockStart)
	t.Logf("write-timeout=%v reclaim=%v (contract bound 2x=%v)", writeTimeout, elapsed, 2*writeTimeout)
	// The deadline itself is writeTimeout from arming to return; cleanup adds
	// scheduling. Allow slack for heavily instrumented -race runs while still
	// catching a leaked/indefinite request.
	if elapsed > 2*writeTimeout+300*time.Millisecond {
		t.Fatalf("reclaim took %v, exceeding 2x write timeout plus slack", elapsed)
	}

	p := sendErr.Load()
	if p == nil || *p == nil {
		t.Fatal("Send returned nil after a timed-out write")
	}
	if !errors.Is(*p, ErrWriteTimeout) || !errors.Is(*p, ErrStreamClosed) {
		t.Fatalf("Send error %v must wrap ErrWriteTimeout and ErrStreamClosed", *p)
	}
	if calls := w.writes.Load(); calls != 1 {
		t.Fatalf("Write calls = %d, want exactly 1 (no retry/terminal write after abort)", calls)
	}
}

// lcAcceptDisconnectWriter counts writes started after the request context is
// canceled and exposes a cleanup counter via the test.
type lcAcceptDisconnectWriter struct {
	http.ResponseWriter
	reqCtx            context.Context
	writesAfterCancel atomic.Int32
	writeCalls        atomic.Int32
}

func (w *lcAcceptDisconnectWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (w *lcAcceptDisconnectWriter) Write(p []byte) (int, error) {
	w.writeCalls.Add(1)
	if w.reqCtx.Err() != nil {
		w.writesAfterCancel.Add(1)
	}
	return w.ResponseWriter.Write(p)
}

// TestStreamLifecycleAcceptance_A3_DisconnectNoFurtherWriteOnceCleanup verifies
// A3 over a real server: canceling the client stops further writes and runs the
// handler cleanup exactly once; the server does not hang on close.
func TestStreamLifecycleAcceptance_A3_DisconnectNoFurtherWriteOnceCleanup(t *testing.T) {
	var cleanups atomic.Int32
	released := make(chan struct{})
	var releaseOnce sync.Once
	var watchPtr atomic.Pointer[lcAcceptDisconnectWriter]

	app := NewApp(
		WithStreamWriteTimeout(5*time.Second),
		WithStreamHeartbeat(20*time.Millisecond),
		WithHTTPMiddleware(func(next http.Handler) http.Handler {
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				cw := &lcAcceptDisconnectWriter{ResponseWriter: w, reqCtx: r.Context()}
				watchPtr.Store(cw)
				next.ServeHTTP(cw, r)
			})
		}),
	)
	app.Service("LCA").Stream("Watch", func(ctx context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
		defer func() {
			cleanups.Add(1)
			releaseOnce.Do(func() { close(released) })
		}()
		i := int64(0)
		tk := time.NewTicker(15 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tk.C:
				i++
				if err := sw.Send(lcAcceptEvent{Seq: i}); err != nil {
					return err
				}
			}
		}
	})

	srv := httptest.NewServer(app.Handler())
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, srv.URL+"/LCA/Watch", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")

	respCh := make(chan *http.Response, 1)
	errCh := make(chan error, 1)
	go func() {
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			errCh <- err
			return
		}
		respCh <- resp
	}()
	var resp *http.Response
	select {
	case resp = <-respCh:
	case err := <-errCh:
		t.Fatalf("request failed: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("no response")
	}
	defer resp.Body.Close()

	br := bufio.NewReader(resp.Body)
	for events := 0; events < 2; {
		f, err := lcAcceptReadFrame(br)
		if err != nil {
			t.Fatalf("reading live events: %v", err)
		}
		if len(f.Data) > 0 {
			events++
		}
	}
	cancel()

	lcAcceptWait(t, released, 3*time.Second, "handler did not release after disconnect")
	time.Sleep(400 * time.Millisecond) // window for a stray heartbeat/event write

	if got := cleanups.Load(); got != 1 {
		t.Fatalf("cleanup count = %d, want 1", got)
	}
	watch := watchPtr.Load()
	if watch == nil {
		t.Fatal("middleware writer not installed")
	}
	if n := watch.writesAfterCancel.Load(); n != 0 {
		t.Fatalf("%d Write(s) started after request cancellation", n)
	}

	closeDone := make(chan struct{})
	go func() { srv.Close(); close(closeDone) }()
	select {
	case <-closeDone:
	case <-time.After(3 * time.Second):
		t.Fatal("server.Close hung; stream connection likely leaked")
	}
}

type lcAcceptRaceReq struct {
	ID int `json:"id"`
}

type lcAcceptHook struct {
	released chan struct{}
	once     sync.Once
	cleanups atomic.Int32
	received atomic.Int64
}

func newLcAcceptHook() *lcAcceptHook { return &lcAcceptHook{released: make(chan struct{})} }

func (h *lcAcceptHook) cleanup() {
	h.cleanups.Add(1)
	h.once.Do(func() { close(h.released) })
}

// TestStreamLifecycleAcceptance_A4_ConcurrentIsolation verifies A4 at a
// reduced but still highly concurrent scale (64 healthy streams plus one
// disconnect/timeout racer): the racer cleans up exactly once and is reclaimed,
// every healthy stream keeps delivering ordered events, all handlers release on
// client shutdown, and goroutines settle. The full 200-stream budget is
// covered by TestStreamLifecycleAcceptance_A5_Load200Budget.
func TestStreamLifecycleAcceptance_A4_ConcurrentIsolation(t *testing.T) {
	const healthy = 64
	const total = healthy + 1
	hooks := make([]*lcAcceptHook, total)
	for i := range hooks {
		hooks[i] = newLcAcceptHook()
	}

	app := NewApp(WithStreamWriteTimeout(300*time.Millisecond), WithStreamHeartbeat(0))
	app.Service("LCA").Stream("Race", func(ctx context.Context, req lcAcceptRaceReq, sw StreamWriter[lcAcceptEvent]) error {
		h := hooks[req.ID]
		defer h.cleanup()
		interval := 100 * time.Millisecond
		pad := ""
		if req.ID == 0 {
			interval = 5 * time.Millisecond
			pad = strings.Repeat("z", 4096)
		}
		tk := time.NewTicker(interval)
		defer tk.Stop()
		seq := int64(0)
		for {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-tk.C:
				seq++
				if err := sw.Send(lcAcceptEvent{Seq: seq, Pad: pad}); err != nil {
					return err
				}
			}
		}
	})

	srv := httptest.NewServer(app.Handler())
	defer srv.Close()
	baseGoroutines := runtime.NumGoroutine()

	clientCtx, cancelClients := context.WithCancel(context.Background())
	defer cancelClients()
	var wg sync.WaitGroup
	clientErrs := make(chan error, healthy)

	for id := 1; id <= healthy; id++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			req, err := http.NewRequestWithContext(clientCtx, http.MethodPost, srv.URL+"/LCA/Race",
				strings.NewReader(fmt.Sprintf(`{"id":%d}`, id)))
			if err != nil {
				clientErrs <- err
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				clientErrs <- err
				return
			}
			defer resp.Body.Close()
			br := bufio.NewReader(resp.Body)
			var want int64 = 1
			for {
				f, err := lcAcceptReadFrame(br)
				if err != nil {
					return
				}
				if len(f.Data) == 0 {
					continue
				}
				var env lcAcceptEnvelope
				if err := json.Unmarshal([]byte(strings.Join(f.Data, "\n")), &env); err != nil {
					clientErrs <- err
					return
				}
				if env.Error != nil {
					clientErrs <- fmt.Errorf("stream %d error event: %+v", id, env.Error)
					return
				}
				if env.Result.Seq != want {
					clientErrs <- fmt.Errorf("stream %d ordering: want %d got %d", id, want, env.Result.Seq)
					return
				}
				want++
				hooks[id].received.Add(1)
			}
		}(id)
	}

	deadline := time.Now().Add(5 * time.Second)
	for id := 1; id <= healthy; id++ {
		for hooks[id].received.Load() < 8 {
			if time.Now().After(deadline) {
				t.Fatalf("healthy stream %d received only %d events", id, hooks[id].received.Load())
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	// Racer: raw TCP client reads one frame then stops reading and actively
	// closes, racing the 300ms write timeout.
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatalf("dial racer: %v", err)
	}
	raceDone := make(chan struct{})
	go func() {
		defer close(raceDone)
		defer conn.Close()
		body := `{"id":0}`
		req := "POST /LCA/Race HTTP/1.1\r\nHost: " + srv.Listener.Addr().String() +
			"\r\nContent-Type: application/json\r\nContent-Length: " + strconv.Itoa(len(body)) +
			"\r\nConnection: keep-alive\r\n\r\n" + body
		if _, err := conn.Write([]byte(req)); err != nil {
			t.Errorf("racer write: %v", err)
			return
		}
		br := bufio.NewReader(conn)
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if line == "\r\n" || line == "\n" {
				break
			}
		}
		for {
			line, err := br.ReadString('\n')
			if err != nil {
				return
			}
			if line == "\n" || line == "\r\n" {
				break
			}
		}
		time.Sleep(120 * time.Millisecond)
	}()

	lcAcceptWait(t, hooks[0].released, 5*time.Second, "racing stream not reclaimed")
	<-raceDone
	if got := hooks[0].cleanups.Load(); got != 1 {
		t.Fatalf("racer cleanup count = %d, want 1", got)
	}

	time.Sleep(500 * time.Millisecond)
	for id := 1; id <= healthy; id++ {
		if n := hooks[id].received.Load(); n < 12 {
			t.Fatalf("healthy stream %d stalled after race: %d events", id, n)
		}
	}
	select {
	case err := <-clientErrs:
		t.Fatalf("healthy client error during race: %v", err)
	default:
	}

	cancelClients()
	wg.Wait()
	for id := 1; id <= healthy; id++ {
		lcAcceptWait(t, hooks[id].released, 3*time.Second, fmt.Sprintf("healthy stream %d not released", id))
		if got := hooks[id].cleanups.Load(); got != 1 {
			t.Fatalf("healthy stream %d cleanup count = %d", id, got)
		}
	}

	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		runtime.GC()
		if n := runtime.NumGoroutine(); n <= baseGoroutines+24 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("goroutine leak: baseline=%d now=%d", baseGoroutines, runtime.NumGoroutine())
}

// lcAcceptFlushOnlyWriter supports Flush but has no SetWriteDeadline and no
// Unwrap chain.
type lcAcceptFlushOnlyWriter struct {
	header http.Header
	body   strings.Builder
}

func newLcAcceptFlushOnlyWriter() *lcAcceptFlushOnlyWriter {
	return &lcAcceptFlushOnlyWriter{header: make(http.Header)}
}

func (w *lcAcceptFlushOnlyWriter) Header() http.Header { return w.header }
func (w *lcAcceptFlushOnlyWriter) WriteHeader(int)     {}
func (w *lcAcceptFlushOnlyWriter) Flush()              {}
func (w *lcAcceptFlushOnlyWriter) Write(p []byte) (int, error) {
	return w.body.Write(p)
}

// TestStreamLifecycleAcceptance_A6_FlushOnlyWriter verifies A6: with a positive
// write timeout configured but a writer that only supports flush, streaming
// succeeds and is not rejected for missing deadline support.
func TestStreamLifecycleAcceptance_A6_FlushOnlyWriter(t *testing.T) {
	w := newLcAcceptFlushOnlyWriter()
	app := NewApp(
		WithStreamWriteTimeout(5*time.Second),
		WithStreamHeartbeat(20*time.Millisecond),
	)
	app.Service("LCA").Stream("Plain", func(_ context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
		for i := int64(1); i <= 5; i++ {
			if err := sw.Send(lcAcceptEvent{Seq: i}); err != nil {
				return err
			}
		}
		time.Sleep(80 * time.Millisecond)
		return nil
	})

	req := httptest.NewRequest(http.MethodPost, "/LCA/Plain", strings.NewReader(`{}`))
	app.Handler().ServeHTTP(w, req)

	var seqs []int64
	heartbeats := 0
	for _, f := range lcAcceptParseAll(t, strings.NewReader(w.body.String())) {
		if len(f.Data) > 0 {
			var env lcAcceptEnvelope
			if err := json.Unmarshal([]byte(strings.Join(f.Data, "\n")), &env); err != nil {
				t.Fatalf("bad data frame: %v", err)
			}
			seqs = append(seqs, env.Result.Seq)
		} else if len(f.Comments) > 0 {
			heartbeats++
		}
	}
	if len(seqs) != 5 {
		t.Fatalf("events = %v, want 1..5 (raw=%q)", seqs, w.body.String())
	}
	for i, seq := range seqs {
		if seq != int64(i+1) {
			t.Fatalf("ordering broken: %v", seqs)
		}
	}
	if heartbeats == 0 {
		t.Fatalf("expected heartbeats; raw=%q", w.body.String())
	}
	if ct := w.header.Get("Content-Type"); !strings.HasPrefix(ct, "text/event-stream") {
		t.Fatalf("Content-Type = %q", ct)
	}
}

// lcAcceptShortWriteWriter fails the first real event Write in the requested
// mode.
type lcAcceptShortWriteWriter struct {
	header http.Header
	mode   string
	writes atomic.Int32
}

func newLcAcceptShortWriteWriter(mode string) *lcAcceptShortWriteWriter {
	return &lcAcceptShortWriteWriter{header: make(http.Header), mode: mode}
}

func (w *lcAcceptShortWriteWriter) Header() http.Header              { return w.header }
func (w *lcAcceptShortWriteWriter) WriteHeader(int)                  {}
func (w *lcAcceptShortWriteWriter) Flush()                           {}
func (w *lcAcceptShortWriteWriter) SetWriteDeadline(time.Time) error { return nil }

func (w *lcAcceptShortWriteWriter) Write(p []byte) (int, error) {
	if w.writes.Add(1) == 1 && len(p) > 0 {
		switch w.mode {
		case "partial-error":
			return 1, errors.New("partial event write")
		case "short-nil":
			return len(p) - 1, nil
		default:
			return 0, errors.New("connection reset by peer")
		}
	}
	return len(p), nil
}

// TestStreamLifecycleAcceptance_A7_ShortWriteFails verifies A7: partial writes
// and write errors terminate the request as a transport failure, release the
// producer, propagate failure to Send, and never commit a success state.
func TestStreamLifecycleAcceptance_A7_ShortWriteFails(t *testing.T) {
	for _, mode := range []string{"partial-error", "short-nil", "error"} {
		t.Run(mode, func(t *testing.T) {
			w := newLcAcceptShortWriteWriter(mode)
			released := make(chan struct{})
			var once sync.Once
			var sendErr atomic.Pointer[error]

			app := NewApp(WithStreamWriteTimeout(time.Second), WithStreamHeartbeat(0))
			app.Service("LCA").Stream("Bad", func(_ context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
				defer once.Do(func() { close(released) })
				err := sw.Send(lcAcceptEvent{Seq: 1})
				sendErr.Store(&err)
				return err
			})

			req := httptest.NewRequest(http.MethodPost, "/LCA/Bad", nil)
			out := lcAcceptServeAsync(app, w, req)
			select {
			case res := <-out:
				if res.recovered != http.ErrAbortHandler {
					t.Fatalf("recovered %v, want http.ErrAbortHandler", res.recovered)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("ServeHTTP did not terminate after write failure")
			}
			lcAcceptWait(t, released, 2*time.Second, "producer not released")

			p := sendErr.Load()
			if p == nil || *p == nil {
				t.Fatal("Send succeeded despite failed write")
			}
			if !errors.Is(*p, ErrStreamClosed) {
				t.Fatalf("Send error %v does not wrap ErrStreamClosed", *p)
			}
			if calls := w.writes.Load(); calls != 1 {
				t.Fatalf("Write calls = %d, want 1", calls)
			}
		})
	}
}

// TestStreamLifecycleAcceptance_A5_Load200Budget runs the production budget
// scenario: 200 concurrent streams at one event per second each for ~6s. It
// asserts zero client errors, the 256MB heap peak, and P95 E2E latency <=
// 200ms. This is the in-repo counterpart of the external load harness.
func TestStreamLifecycleAcceptance_A5_Load200Budget(t *testing.T) {
	if testing.Short() {
		t.Skip("load budget test skipped in -short mode")
	}
	const n = 200
	const duration = 6 * time.Second

	app := NewApp(WithStreamWriteTimeout(10*time.Second), WithStreamHeartbeat(0))
	app.Service("LCA").Stream("Load", func(ctx context.Context, _ Empty, sw StreamWriter[lcAcceptEvent]) error {
		tk := time.NewTicker(time.Second)
		defer tk.Stop()
		seq := int64(0)
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-tk.C:
				seq++
				if err := sw.Send(lcAcceptEvent{Seq: seq, Ts: time.Now().UnixMilli()}); err != nil {
					return err
				}
			}
		}
	})
	srv := httptest.NewServer(app.Handler())
	defer srv.Close()

	clientCtx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var (
		mu        sync.Mutex
		latencies []int64
		received  atomic.Int64
		clientErr atomic.Int32
		wg        sync.WaitGroup
	)
	transport := &http.Transport{MaxIdleConns: n, MaxIdleConnsPerHost: n}
	client := &http.Client{Transport: transport}
	defer transport.CloseIdleConnections()

	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(clientCtx, http.MethodPost, srv.URL+"/LCA/Load", strings.NewReader(`{}`))
			if err != nil {
				clientErr.Add(1)
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				clientErr.Add(1)
				return
			}
			defer resp.Body.Close()
			br := bufio.NewReader(resp.Body)
			for {
				f, err := lcAcceptReadFrame(br)
				if err != nil {
					return
				}
				for _, d := range f.Data {
					var env lcAcceptEnvelope
					if err := json.Unmarshal([]byte(d), &env); err != nil || env.Error != nil {
						clientErr.Add(1)
						return
					}
					received.Add(1)
					lat := time.Now().UnixMilli() - env.Result.Ts
					mu.Lock()
					latencies = append(latencies, lat)
					mu.Unlock()
				}
			}
		}()
	}

	var peakHeap atomic.Uint64
	sampStop := make(chan struct{})
	var sampWG sync.WaitGroup
	sampWG.Add(1)
	go func() {
		defer sampWG.Done()
		tk := time.NewTicker(200 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-sampStop:
				return
			case <-tk.C:
				var ms runtime.MemStats
				runtime.ReadMemStats(&ms)
				for {
					old := peakHeap.Load()
					if ms.HeapAlloc <= old || peakHeap.CompareAndSwap(old, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	time.Sleep(duration)
	cancel()
	wg.Wait()
	close(sampStop)
	sampWG.Wait()

	if clientErr.Load() != 0 {
		t.Fatalf("clients reported %d errors", clientErr.Load())
	}
	if recvd := received.Load(); recvd < int64(n)*4 {
		t.Fatalf("received %d events, want at least %d", recvd, int64(n)*4)
	}
	if peak := peakHeap.Load(); peak > 256<<20 {
		t.Fatalf("peak HeapAlloc = %d MiB exceeds 256 MiB", peak>>20)
	}

	mu.Lock()
	lats := append([]int64(nil), latencies...)
	mu.Unlock()
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	if len(lats) == 0 {
		t.Fatal("no latency samples")
	}
	p95 := lats[int(float64(len(lats))*0.95)]
	t.Logf("A5 load: received=%d peakHeap=%dMiB p50=%dms p95=%dms max=%dms",
		received.Load(), peakHeap.Load()>>20, lats[len(lats)/2], p95, lats[len(lats)-1])
	if p95 > 200 {
		t.Fatalf("P95 latency %dms exceeds 200ms", p95)
	}
}
