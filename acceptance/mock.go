// Package acceptance provides the local, scriptable mock Centrifugo HTTP API
// used by the task-68393 acceptance suite (checks A1-A10). It is a self-contained
// test fixture: it speaks the /api/<method> wire protocol gocent uses and lets
// a script decide, per channel occurrence, whether a publication succeeds,
// fails temporarily (code 100, temporary=true) or fails permanently
// (code 102 unknown channel / 108 not available).
package acceptance

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// OutcomeKind is what the mock answers for one channel entry.
type OutcomeKind int

const (
	// OutOK answers with a successful publish result.
	OutOK OutcomeKind = iota
	// OutTemp answers with Centrifugo's temporary internal error (code 100,
	// temporary=true), which gocent considers retryable.
	OutTemp
	// OutPerm answers with a permanent unknown-channel error (code 102),
	// which no retry may fix.
	OutPerm
)

// Outcome is one scripted answer for a channel occurrence.
type Outcome struct {
	Kind      OutcomeKind
	Code      uint32
	Message   string
	Temporary bool
}

// OK is a successful outcome.
func OK() Outcome { return Outcome{Kind: OutOK} }

// Temp is a temporary failure: code 100 with temporary=true, as Centrifugo
// marks a broker unavailable.
func Temp() Outcome {
	return Outcome{Kind: OutTemp, Code: 100, Message: "internal server error", Temporary: true}
}

// Perm is a permanent failure with the given Centrifugo error code.
func Perm(code uint32, message string) Outcome {
	return Outcome{Kind: OutPerm, Code: code, Message: message}
}

func (o Outcome) errorMap() map[string]any {
	return map[string]any{
		"code":      o.Code,
		"message":   o.Message,
		"temporary": o.Temporary,
	}
}

// BroadcastLog records one broadcast command the mock carried, whether it
// arrived at /api/broadcast directly or as one command of /api/batch.
type BroadcastLog struct {
	// Key is the idempotency key the request carried ("" when absent).
	Key string
	// Channels is the exact ordered channel list of that broadcast. Duplicate
	// names are kept as separate entries.
	Channels []string
	// ViaBatch is true when the broadcast was a command of an automatic batch.
	ViaBatch bool
}

// RequestLog records one HTTP request the mock received.
type RequestLog struct {
	Path       string
	StatusCode int
}

// ScriptedMock is a scriptable Centrifugo HTTP API over httptest. It is safe
// for concurrent use.
type ScriptedMock struct {
	t      testing.TB
	server *httptest.Server

	mu         sync.Mutex
	scripts    map[string][]Outcome
	policy     func(channel string, encounter int) Outcome
	hits       map[string]int
	offsets    map[string]uint64
	broadcasts []BroadcastLog
	requests   []RequestLog

	inFlight    atomic.Int64
	maxInFlight atomic.Int64
	totalReq    atomic.Int64
	failBatch   atomic.Int64
	delayNanos  atomic.Int64

	gateMu sync.RWMutex
	gate   <-chan struct{}
}

// NewScriptedMock starts the mock on a loopback httptest server and stops it
// when the test or benchmark ends.
func NewScriptedMock(tb testing.TB) *ScriptedMock {
	tb.Helper()
	m := &ScriptedMock{
		t:       tb,
		scripts: map[string][]Outcome{},
		hits:    map[string]int{},
		offsets: map[string]uint64{},
	}
	m.server = httptest.NewServer(http.HandlerFunc(m.serve))
	tb.Cleanup(m.server.Close)
	return m
}

// Addr is the API base URL, such as http://127.0.0.1:port/api.
func (m *ScriptedMock) Addr() string { return m.server.URL + "/api" }

// SetScript installs an ordered outcome queue for channel: the n-th handled
// entry of that channel gets outcomes[n] while n is in range; after the queue
// is exhausted the channel succeeds.
func (m *ScriptedMock) SetScript(channel string, outcomes ...Outcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.scripts[channel] = append([]Outcome(nil), outcomes...)
}

// SetPolicy installs a dynamic outcome function called per channel entry with
// the channel name and its zero-based occurrence count across all handled
// entries of that name. It overrides static scripts.
func (m *ScriptedMock) SetPolicy(policy func(channel string, encounter int) Outcome) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.policy = policy
}

// SetDelay makes every HTTP request wait d before being answered, to let calls
// pile up.
func (m *ScriptedMock) SetDelay(d time.Duration) {
	m.delayNanos.Store(int64(d))
}

// SetGate installs a gate every request waits on before being handled. The
// gate is an open channel until the test closes it; passing nil removes it.
// Closing the channel releases every parked request.
func (m *ScriptedMock) SetGate(gate <-chan struct{}) {
	m.gateMu.Lock()
	m.gate = gate
	m.gateMu.Unlock()
}

// FailNextBatches makes the next n /api/batch HTTP requests fail as a whole
// with HTTP 503 before any command is processed (a proxy/gateway failure).
func (m *ScriptedMock) FailNextBatches(n int64) { m.failBatch.Store(n) }

// InFlight is the number of HTTP requests currently being handled.
func (m *ScriptedMock) InFlight() int64 { return m.inFlight.Load() }

// MaxInFlightObserved is the peak number of concurrent HTTP requests.
func (m *ScriptedMock) MaxInFlightObserved() int64 { return m.maxInFlight.Load() }

// RequestCount is how many HTTP requests reached the handler.
func (m *ScriptedMock) RequestCount() int64 { return m.totalReq.Load() }

// WaitInFlight polls until at least n requests are in flight, or times out.
func (m *ScriptedMock) WaitInFlight(n int64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if m.inFlight.Load() >= n {
			return true
		}
		time.Sleep(2 * time.Millisecond)
	}
	return m.inFlight.Load() >= n
}

// Broadcasts returns a copy of every broadcast command the mock carried, in
// arrival order.
func (m *ScriptedMock) Broadcasts() []BroadcastLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]BroadcastLog, len(m.broadcasts))
	for i, b := range m.broadcasts {
		out[i] = BroadcastLog{Key: b.Key, ViaBatch: b.ViaBatch, Channels: append([]string(nil), b.Channels...)}
	}
	return out
}

// ChannelHits is how many channel entries the mock handled for name (each
// entry of a repeated name counts).
func (m *ScriptedMock) ChannelHits(channel string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hits[channel]
}

// Requests returns a copy of the request log.
func (m *ScriptedMock) Requests() []RequestLog {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]RequestLog(nil), m.requests...)
}

func (m *ScriptedMock) trackMax(n int64) {
	for {
		cur := m.maxInFlight.Load()
		if n <= cur || m.maxInFlight.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (m *ScriptedMock) outcomeFor(channel string) Outcome {
	m.mu.Lock()
	defer m.mu.Unlock()
	enc := m.hits[channel]
	m.hits[channel] = enc + 1
	if m.policy != nil {
		return m.policy(channel, enc)
	}
	if s := m.scripts[channel]; len(s) > 0 {
		if enc < len(s) {
			return s[enc]
		}
	}
	return Outcome{Kind: OutOK}
}

func (m *ScriptedMock) nextOffset(channel string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.offsets[channel]++
	return m.offsets[channel]
}

func (m *ScriptedMock) recordRequest(path string, status int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.requests = append(m.requests, RequestLog{Path: path, StatusCode: status})
}

func (m *ScriptedMock) serve(w http.ResponseWriter, r *http.Request) {
	n := m.inFlight.Add(1)
	defer m.inFlight.Add(-1)
	m.trackMax(n)
	m.totalReq.Add(1)

	body, err := io.ReadAll(r.Body)
	if err != nil {
		m.t.Errorf("mock reading body: %v", err)
		return
	}

	m.gateMu.RLock()
	gate := m.gate
	m.gateMu.RUnlock()
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	if d := m.delayNanos.Load(); d > 0 {
		timer := time.NewTimer(time.Duration(d))
		select {
		case <-timer.C:
		case <-r.Context().Done():
			timer.Stop()
			return
		}
		timer.Stop()
	}
	if r.Context().Err() != nil {
		return
	}

	path := r.URL.Path
	if strings.HasSuffix(path, "/batch") && m.failBatch.Load() > 0 {
		m.failBatch.Add(-1)
		m.recordRequest(path, http.StatusServiceUnavailable)
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte(`{"error":{"code":503,"message":"gateway unavailable"}}`))
		return
	}

	method, ok := strings.CutPrefix(path, "/api/")
	if !ok {
		m.recordRequest(path, http.StatusNotFound)
		w.WriteHeader(http.StatusNotFound)
		return
	}

	switch method {
	case "batch":
		m.serveBatch(w, body, path)
	case "broadcast":
		m.serveBroadcast(w, body, path, false)
	case "publish":
		m.servePublish(w, body, path)
	default:
		m.recordRequest(path, http.StatusNotFound)
		w.WriteHeader(http.StatusNotFound)
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}

type apiError struct {
	Code    uint32 `json:"code"`
	Message string `json:"message"`
}

func (m *ScriptedMock) serveBroadcast(w http.ResponseWriter, body []byte, path string, viaBatch bool) {
	responses, cmdErr := m.broadcastResponses(body, viaBatch)
	m.recordRequest(path, http.StatusOK)
	if cmdErr != nil {
		writeJSON(w, http.StatusOK, map[string]any{"error": cmdErr})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"result": map[string]any{"responses": responses}})
}

// broadcastResponses builds the per-channel responses of one broadcast
// command and records the broadcast in the log.
func (m *ScriptedMock) broadcastResponses(body []byte, viaBatch bool) ([]map[string]any, *apiError) {
	var req struct {
		Channels       []string `json:"channels"`
		IdempotencyKey string   `json:"idempotency_key"`
	}
	if err := json.Unmarshal(body, &req); err != nil || len(req.Channels) == 0 {
		return nil, &apiError{Code: 107, Message: "bad request"}
	}
	m.mu.Lock()
	m.broadcasts = append(m.broadcasts, BroadcastLog{
		Key:      req.IdempotencyKey,
		Channels: append([]string(nil), req.Channels...),
		ViaBatch: viaBatch,
	})
	m.mu.Unlock()

	responses := make([]map[string]any, len(req.Channels))
	for i, ch := range req.Channels {
		o := m.outcomeFor(ch)
		if o.Kind == OutOK {
			off := m.nextOffset(ch)
			responses[i] = map[string]any{
				"result": map[string]any{"offset": off, "epoch": "e-" + ch},
			}
			continue
		}
		em := o.errorMap()
		responses[i] = map[string]any{"error": em}
	}
	return responses, nil
}

func (m *ScriptedMock) servePublish(w http.ResponseWriter, body []byte, path string) {
	var req struct {
		Channel string `json:"channel"`
	}
	if err := json.Unmarshal(body, &req); err != nil || req.Channel == "" {
		m.recordRequest(path, http.StatusOK)
		writeJSON(w, http.StatusOK, map[string]any{"error": apiError{Code: 107, Message: "bad request"}})
		return
	}
	o := m.outcomeFor(req.Channel)
	m.recordRequest(path, http.StatusOK)
	if o.Kind != OutOK {
		writeJSON(w, http.StatusOK, map[string]any{"error": o.errorMap()})
		return
	}
	off := m.nextOffset(req.Channel)
	writeJSON(w, http.StatusOK, map[string]any{
		"result": map[string]any{"offset": off, "epoch": "e-" + req.Channel},
	})
}

func (m *ScriptedMock) serveBatch(w http.ResponseWriter, body []byte, path string) {
	var req struct {
		Commands []map[string]json.RawMessage `json:"commands"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		m.recordRequest(path, http.StatusBadRequest)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	replies := make([]map[string]any, len(req.Commands))
	for i, cmd := range req.Commands {
		if len(cmd) != 1 {
			m.t.Errorf("batch command %d has %d fields, want exactly one", i, len(cmd))
			replies[i] = map[string]any{"error": apiError{Code: 107, Message: "bad batch command"}}
			continue
		}
		for method, params := range cmd {
			switch method {
			case "broadcast":
				responses, cmdErr := m.broadcastResponses(params, true)
				if cmdErr != nil {
					replies[i] = map[string]any{"error": cmdErr}
				} else {
					replies[i] = map[string]any{"broadcast": map[string]any{"responses": responses}}
				}
			case "publish":
				var p struct {
					Channel string `json:"channel"`
				}
				_ = json.Unmarshal(params, &p)
				o := m.outcomeFor(p.Channel)
				if o.Kind != OutOK {
					replies[i] = map[string]any{"error": o.errorMap()}
				} else {
					off := m.nextOffset(p.Channel)
					replies[i] = map[string]any{"publish": map[string]any{"offset": off, "epoch": "e-" + p.Channel}}
				}
			default:
				replies[i] = map[string]any{"error": apiError{Code: 104, Message: "not found"}}
			}
		}
	}
	m.recordRequest(path, http.StatusOK)
	writeJSON(w, http.StatusOK, map[string]any{"replies": replies})
}
