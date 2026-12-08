package api

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/b0bbywan/go-odio-api/backend"
	"github.com/b0bbywan/go-odio-api/events"
)

// sseFrame is one parsed SSE event frame.
type sseFrame struct {
	id    uint64
	event string
	data  string
}

// sseClient is a real HTTP SSE consumer used by the end-to-end tests.
type sseClient struct {
	resp   *http.Response
	sc     *bufio.Scanner
	frames chan sseFrame
	done   chan struct{}
	cancel context.CancelFunc
	once   sync.Once
}

func newSSEClient(t *testing.T, srv *httptest.Server, path string, header http.Header) *sseClient {
	t.Helper()

	ctx, cancel := context.WithCancel(context.Background())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+path, nil)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	for k, vs := range header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("open SSE connection: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		body := make([]byte, 512)
		_, _ = resp.Body.Read(body)
		t.Fatalf("SSE status = %d, want 200 (body: %s)", resp.StatusCode, body)
	}

	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64*1024), 1<<20)

	c := &sseClient{
		resp:   resp,
		sc:     sc,
		frames: make(chan sseFrame, 512),
		done:   make(chan struct{}),
		cancel: cancel,
	}
	go c.readLoop()
	t.Cleanup(c.close)
	return c
}

func (c *sseClient) readLoop() {
	defer close(c.done)
	var f sseFrame
	dispatch := func() {
		if f.event != "" || f.data != "" {
			select {
			case c.frames <- f:
			default:
				// Test readers must keep up; a full buffer means the test is
				// not consuming, but never block the scanner forever.
			}
		}
		f = sseFrame{}
	}
	for c.sc.Scan() {
		line := c.sc.Text()
		switch {
		case line == "":
			dispatch()
		case strings.HasPrefix(line, "id:"):
			id, _ := strconv.ParseUint(strings.TrimSpace(strings.TrimPrefix(line, "id:")), 10, 64)
			f.id = id
		case strings.HasPrefix(line, "event:"):
			f.event = strings.TrimSpace(strings.TrimPrefix(line, "event:"))
		case strings.HasPrefix(line, "data:"):
			f.data = strings.TrimPrefix(line, "data:")
			f.data = strings.TrimPrefix(f.data, " ")
		}
	}
	// Connection ended: dispatch a trailing frame if the server closed without
	// a final blank line (our handler always terminates frames properly).
}

func (c *sseClient) nextFrame(timeout time.Duration) (sseFrame, bool) {
	select {
	case f := <-c.frames:
		return f, true
	case <-time.After(timeout):
		return sseFrame{}, false
	}
}

// waitForFrameID reads frames until one with the given id arrives or timeout.
func (c *sseClient) waitForFrameID(t *testing.T, id uint64, timeout time.Duration) sseFrame {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("timed out waiting for SSE frame id=%d", id)
		}
		f, ok := c.nextFrame(remaining)
		if !ok {
			t.Fatalf("timed out waiting for SSE frame id=%d", id)
		}
		if f.id == id {
			return f
		}
	}
}

func (c *sseClient) close() {
	c.once.Do(func() {
		c.cancel()
		_ = c.resp.Body.Close()
		<-c.done
	})
}

// newResumeBroadcaster builds a broadcaster fed by a buffered upstream and
// waits until seq n is published.
func newResumeBroadcaster(t *testing.T, n int) (*backend.Broadcaster, chan<- events.Event, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	upstream := make(chan events.Event, 64)
	b := backend.NewBroadcaster(ctx, upstream)
	for i := 1; i <= n; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: map[string]int{"rev": i}}
	}
	waitForSeqInAPITest(t, b, uint64(n))
	return b, upstream, cancel
}

func waitForSeqInAPITest(t *testing.T, b *backend.Broadcaster, seq uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for b.LatestSeq() < seq {
		if time.Now().After(deadline) {
			t.Fatalf("broadcaster never reached seq %d (latest=%d)", seq, b.LatestSeq())
		}
		time.Sleep(time.Millisecond)
	}
}

func TestParseResumeCursor(t *testing.T) {
	tests := []struct {
		name   string
		header string
		query  string
		want   uint64
	}{
		{"absent", "", "", 0},
		{"last-event-id header", "42", "", 42},
		{"since query", "", "?since=7", 7},
		{"lastEventId query", "", "?lastEventId=9", 9},
		{"last_event_id query", "", "?last_event_id=11", 11},
		{"header wins over query", "3", "?since=99", 3},
		{"malformed header ignored", "abc", "", 0},
		{"comma list takes first", "5,6", "", 5},
		{"whitespace", "  13 ", "", 13},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/events"+tc.query, nil)
			if tc.header != "" {
				req.Header.Set("Last-Event-ID", tc.header)
			}
			if got := parseResumeCursor(req); got != tc.want {
				t.Errorf("parseResumeCursor = %d, want %d", got, tc.want)
			}
		})
	}
}

// TestSSEHandler_ReplayByLastEventID verifies the standard resume path: a
// reconnecting client echoes Last-Event-ID and receives exactly the missed
// sequences with id: lines, in order.
func TestSSEHandler_ReplayByLastEventID(t *testing.T) {
	b, _, cancel := newResumeBroadcaster(t, 5)
	defer cancel()

	srv := httptest.NewServer(sseHandler(b))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	hdr := http.Header{}
	hdr.Set("Last-Event-ID", "2")
	c := newSSEClient(t, srv, "/events", hdr)

	connected, ok := c.nextFrame(2 * time.Second)
	if !ok || connected.event != events.TypeServerInfo {
		t.Fatalf("expected connected server.info first, got %+v ok=%v", connected, ok)
	}

	var ids []uint64
	for _, wantID := range []uint64{3, 4, 5} {
		f := c.waitForFrameID(t, wantID, 2*time.Second)
		if f.event != events.TypeServiceUpdated {
			t.Errorf("frame %d event = %q, want %s", wantID, f.event, events.TypeServiceUpdated)
		}
		var data map[string]int
		if err := json.Unmarshal([]byte(f.data), &data); err != nil {
			t.Fatalf("unmarshal data %q: %v", f.data, err)
		}
		if data["rev"] != int(wantID) {
			t.Errorf("frame id %d payload rev = %d, want %d", wantID, data["rev"], wantID)
		}
		ids = append(ids, f.id)
	}
	if fmt.Sprint(ids) != "[3 4 5]" {
		t.Errorf("replayed ids = %v, want [3 4 5]", ids)
	}

	// No more frames (no live events after the initial batch).
	if f, ok := c.nextFrame(200 * time.Millisecond); ok {
		t.Errorf("unexpected frame after replay: id=%d event=%s", f.id, f.event)
	}
}

// TestSSEHandler_ReplaySinceQuery verifies the ?since=<seq> resume variant.
func TestSSEHandler_ReplaySinceQuery(t *testing.T) {
	b, _, cancel := newResumeBroadcaster(t, 4)
	defer cancel()

	srv := httptest.NewServer(sseHandler(b))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	c := newSSEClient(t, srv, "/events?since=1", nil)
	if f, ok := c.nextFrame(2 * time.Second); !ok || f.event != events.TypeServerInfo {
		t.Fatalf("missing connected frame: %+v", f)
	}
	for _, wantID := range []uint64{2, 3, 4} {
		f := c.waitForFrameID(t, wantID, 2*time.Second)
		if f.event != events.TypeServiceUpdated {
			t.Errorf("frame %d wrong event %q", wantID, f.event)
		}
	}
}

// TestSSEHandler_ReplayThenLiveNoDuplicate verifies a resumed stream continues
// with live sequences without gap or overlap.
func TestSSEHandler_ReplayThenLiveNoDuplicate(t *testing.T) {
	b, upstream, cancel := newResumeBroadcaster(t, 3)
	defer cancel()

	srv := httptest.NewServer(sseHandler(b))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	hdr := http.Header{}
	hdr.Set("Last-Event-ID", "1")
	c := newSSEClient(t, srv, "/events", hdr)
	if f, ok := c.nextFrame(2 * time.Second); !ok || f.event != events.TypeServerInfo {
		t.Fatalf("missing connected frame")
	}

	// Replay carries 2,3; publish live 4,5 while the client is connected.
	for i := 4; i <= 5; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: map[string]int{"rev": i}}
	}

	// Read the full resumed sequence in order and count deliveries.
	seen := map[uint64]int{}
	for _, want := range []uint64{2, 3, 4, 5} {
		f := c.waitForFrameID(t, want, 2*time.Second)
		if f.event != events.TypeServiceUpdated {
			t.Fatalf("frame id=%d event=%q, want %s", want, f.event, events.TypeServiceUpdated)
		}
		seen[f.id]++
	}
	for id := uint64(2); id <= 5; id++ {
		if seen[id] != 1 {
			t.Errorf("seq %d delivered %d times, want exactly 1 (seen=%v)", id, seen[id], seen)
		}
	}

	// No further frame may arrive.
	if f, ok := c.nextFrame(150 * time.Millisecond); ok {
		t.Errorf("unexpected extra frame: id=%d event=%s", f.id, f.event)
	}
}

// TestSSEHandler_SnapshotOnFreshConnect verifies a cursor-less connection gets
// the current full service snapshot once (the disconnect catch-up path for
// clients that do not speak Last-Event-ID).
func TestSSEHandler_SnapshotOnFreshConnect(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := backend.NewBroadcaster(ctx, make(chan events.Event))

	snapshot := func() []events.Event {
		return []events.Event{
			{Type: events.TypeServiceUpdated, Data: map[string]string{"name": "mpd.service", "active_state": "active"}},
			{Type: events.TypeServiceUpdated, Data: map[string]string{"name": "spotifyd.service", "active_state": "inactive"}},
		}
	}
	srv := httptest.NewServer(sseHandler(b, WithSnapshot(snapshot)))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	c := newSSEClient(t, srv, "/events", nil)
	if f, ok := c.nextFrame(2 * time.Second); !ok || f.event != events.TypeServerInfo {
		t.Fatalf("missing connected frame")
	}

	var names []string
	for i := 0; i < 2; i++ {
		f, ok := c.nextFrame(2 * time.Second)
		if !ok {
			t.Fatalf("missing snapshot frame %d", i)
		}
		if f.event != events.TypeServiceUpdated || f.id != 0 {
			t.Fatalf("snapshot frame %d = %+v, want service.updated without id", i, f)
		}
		var data map[string]string
		if err := json.Unmarshal([]byte(f.data), &data); err != nil {
			t.Fatalf("snapshot data: %v", err)
		}
		names = append(names, data["name"])
	}
	if strings.Join(names, ",") != "mpd.service,spotifyd.service" {
		t.Errorf("snapshot names = %v", names)
	}
}

// TestSSEHandler_DisconnectReleasesSubscription verifies that closing the
// client connection makes the handler unsubscribe and the broadcaster drop the
// client count back to zero promptly (the shutdown/cleanup requirement).
func TestSSEHandler_DisconnectReleasesSubscription(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	b := backend.NewBroadcaster(ctx, make(chan events.Event, 4))

	srv := httptest.NewServer(sseHandler(b))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	c := newSSEClient(t, srv, "/events", nil)
	if f, ok := c.nextFrame(2 * time.Second); !ok || f.event != events.TypeServerInfo {
		t.Fatalf("missing connected frame")
	}

	deadline := time.Now().Add(2 * time.Second)
	for b.ClientCount() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b.ClientCount() != 1 {
		t.Fatalf("ClientCount after connect = %d, want 1", b.ClientCount())
	}

	start := time.Now()
	c.close()

	deadline = time.Now().Add(5 * time.Second)
	for b.ClientCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if b.ClientCount() != 0 {
		t.Fatalf("ClientCount after disconnect = %d, want 0", b.ClientCount())
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("subscription release took %v, must be within 5s", elapsed)
	}
}

// TestSSE_20Clients_10Operations_NoLossNoDuplicate is the end-to-end version
// of the fan-out acceptance criterion through the real HTTP SSE handler.
func TestSSE_20Clients_10Operations_NoLossNoDuplicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 64)
	b := backend.NewBroadcaster(ctx, upstream)
	srv := httptest.NewServer(sseHandler(b))
	// Register server close BEFORE creating clients: t.Cleanup runs LIFO, so
	// every SSE client is closed (and unsubscribed) before the test server
	// waits on its active connections.
	t.Cleanup(srv.Close)

	const clients = 20
	conns := make([]*sseClient, clients)
	for i := range conns {
		conns[i] = newSSEClient(t, srv, "/events?backend=systemd", nil)
		f, ok := conns[i].nextFrame(2 * time.Second)
		if !ok || f.event != events.TypeServerInfo {
			t.Fatalf("client %d missing connected frame: %+v", i, f)
		}
	}
	if got := b.ClientCount(); got != clients {
		t.Fatalf("ClientCount = %d, want %d", got, clients)
	}

	const ops = 10
	states := []string{"active", "inactive", "active", "inactive", "active",
		"inactive", "active", "inactive", "active", "inactive"}
	for i := 0; i < ops; i++ {
		upstream <- events.Event{
			Type: events.TypeServiceUpdated,
			Data: map[string]any{"name": "shared.service", "rev": i + 1, "active_state": states[i]},
		}
	}

	var wg sync.WaitGroup
	var failures int64
	for idx, c := range conns {
		wg.Add(1)
		go func(idx int, c *sseClient) {
			defer wg.Done()
			seenID := map[uint64]bool{}
			seenRev := map[int]bool{}
			for want := uint64(1); want <= ops; want++ {
				f, ok := c.nextFrame(3 * time.Second)
				if !ok {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: missed event seq %d", idx, want)
					return
				}
				if f.event != events.TypeServiceUpdated {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: frame %d event=%q", idx, want, f.event)
					return
				}
				if f.id != want {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: id=%d want %d (order/gap)", idx, f.id, want)
					return
				}
				if seenID[f.id] {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: duplicate id %d", idx, f.id)
					return
				}
				seenID[f.id] = true
				var data map[string]any
				if err := json.Unmarshal([]byte(f.data), &data); err != nil {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: bad data: %v", idx, err)
					return
				}
				rev := int(data["rev"].(float64))
				if seenRev[rev] {
					atomic.AddInt64(&failures, 1)
					t.Errorf("client %d: duplicate state revision %d", idx, rev)
					return
				}
				seenRev[rev] = true
			}
			// No duplicate/late extra delivery.
			if f, ok := c.nextFrame(150 * time.Millisecond); ok {
				atomic.AddInt64(&failures, 1)
				t.Errorf("client %d: unexpected extra frame id=%d", idx, f.id)
			}
		}(idx, c)
	}
	wg.Wait()
	if failures != 0 {
		t.Fatalf("%d client failures during 20x10 fan-out", failures)
	}
}
