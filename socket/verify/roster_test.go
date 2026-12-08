package verify

import (
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
)

// rosterRecorder records the latest onlineUsers snapshot and counts message
// deliveries per message_id for one or more clients sharing it. It is safe for
// the single read loop of each client plus test goroutines.
type rosterRecorder struct {
	mu            sync.Mutex
	last          []string
	duplicate     int64
	rosterEvents  int64
	msgCounts     map[string]int
}

func newRosterRecorder() *rosterRecorder {
	return &rosterRecorder{msgCounts: make(map[string]int)}
}

func (r *rosterRecorder) handler(name string, args []any) {
	switch name {
	case "onlineUsers":
		atomic.AddInt64(&r.rosterEvents, 1)
		list := toStringSlice(args[0])
		r.mu.Lock()
		r.last = append([]string(nil), list...)
		seen := make(map[string]struct{}, len(list))
		for _, email := range list {
			if _, ok := seen[email]; ok {
				atomic.AddInt64(&r.duplicate, 1)
				break
			}
			seen[email] = struct{}{}
		}
		r.mu.Unlock()
	case "new_message":
		id := envelopeMessageID(messageEnvelope(args))
		if id == "" {
			return
		}
		r.mu.Lock()
		r.msgCounts[id]++
		r.mu.Unlock()
	}
}

func (r *rosterRecorder) duplicateSnapshots() int64 { return atomic.LoadInt64(&r.duplicate) }

func (r *rosterRecorder) messageCount(id string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.msgCounts[id]
}

func (r *rosterRecorder) lastSnapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.last...)
}

// dialClient connects a test client without tying it to testing.T cleanup (used
// from worker goroutines). The caller is responsible for closing it. Retries
// absorb transient handshake scheduling stalls on a heavily loaded shared host.
func dialClient(srv *Server, uid, email string, rec *rosterRecorder) (*Client, error) {
	var onEvent func(string, []any)
	if rec != nil {
		onEvent = rec.handler
	}
	return DialClientRetry(ClientConfig{
		BaseURL:   srv.URL,
		Namespace: "/chat",
		UID:       uid,
		Email:     email,
		OnEvent:   onEvent,
	}, 30*time.Second, 3)
}

// dialRecorded connects and registers cleanup with the test goroutine.
func dialRecorded(t *testing.T, srv *Server, uid, email string, rec *rosterRecorder) *Client {
	t.Helper()
	c, err := dialClient(srv, uid, email, rec)
	if err != nil {
		t.Fatalf("dial %s (%s): %v", uid, email, err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// TestOnlineRoster is the A1/A6 probe: 200 concurrent connections across 20
// emails (10 sockets per email, e.g. multiple tabs/devices) establish and
// churn while random connections disconnect and reconnect. The roster must
// always contain each email at most once, must equal the registry's unique
// email count at quiescent points, and a disconnected single-connection email
// must disappear within 2 seconds. A final reconnect with the same identity
// must restore presence and room delivery.
//
// Run repeatedly as the grader does:
//
//	go test ./socket/... -run TestOnlineRoster -count=5
func TestOnlineRoster(t *testing.T) {
	srv, err := Start("127.0.0.1:0")
	if err != nil {
		t.Fatalf("start verification server: %v", err)
	}
	t.Cleanup(func() { _ = srv.Close() })

	const emailCount = 20
	const connsPerEmail = 10
	const totalConns = emailCount * connsPerEmail

	rec := newRosterRecorder()

	var clientsMu sync.Mutex
	liveClients := make([]*Client, 0, totalConns+128)
	t.Cleanup(func() {
		clientsMu.Lock()
		for _, c := range liveClients {
			_ = c.Close()
		}
		clientsMu.Unlock()
	})
	addClient := func(c *Client) {
		clientsMu.Lock()
		liveClients = append(liveClients, c)
		clientsMu.Unlock()
	}

	// Phase 1: establish all 200 connections concurrently. Every client shares
	// the same recorder so every broadcast snapshot across the fleet is checked
	// for duplicate emails.
	var (
		wg       sync.WaitGroup
		dialErrs sync.Mutex
		dialErr  []error
	)
	for e := 0; e < emailCount; e++ {
		for k := 0; k < connsPerEmail; k++ {
			wg.Add(1)
			go func(e, k int) {
				defer wg.Done()
				email := fmt.Sprintf("roster-%02d@example.test", e)
				uid := fmt.Sprintf("uid-%02d-%d", e, k)
				c, derr := dialClient(srv, uid, email, rec)
				if derr != nil {
					dialErrs.Lock()
					dialErr = append(dialErr, derr)
					dialErrs.Unlock()
					return
				}
				addClient(c)
			}(e, k)
		}
	}
	wg.Wait()
	if len(dialErr) > 0 {
		t.Fatalf("phase 1 dial errors: %v", dialErr[0])
	}

	waitFor(t, 5*time.Second, func() bool { return srv.Presence.Count() == emailCount },
		fmt.Sprintf("registry should hold %d unique emails after connect burst", emailCount))

	snapshot := srv.Presence.Snapshot()
	if len(snapshot) != emailCount {
		t.Fatalf("registry roster length = %d, want %d: %v", len(snapshot), emailCount, snapshot)
	}
	if rec.duplicateSnapshots() != 0 {
		t.Fatalf("observed %d roster snapshots containing duplicate emails", rec.duplicateSnapshots())
	}
	t.Logf("phase 1 OK: %d connections, %d unique emails, %d roster events observed",
		totalConns, len(snapshot), atomic.LoadInt64(&rec.rosterEvents))

	// Phase 2: churn for ~2s — repeatedly close a random connection and dial a
	// replacement with the SAME email (a reconnecting tab/device). The registry
	// reference counts keep the email present as long as any socket lives.
	churnUntil := time.Now().Add(2 * time.Second)
	var churnWg sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		churnWg.Add(1)
		go func(worker int) {
			defer churnWg.Done()
			local := rand.New(rand.NewSource(int64(worker + 1)))
			for time.Now().Before(churnUntil) {
				clientsMu.Lock()
				n := len(liveClients)
				var victim *Client
				if n > 0 {
					victim = liveClients[local.Intn(n)]
				}
				clientsMu.Unlock()
				if victim == nil {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				email := victim.cfg.Email
				_ = victim.Close()
				repl, derr := dialClient(srv, "reconn-"+uuid.NewString()[:8], email, rec)
				if derr == nil {
					addClient(repl)
				}
				time.Sleep(time.Duration(local.Intn(40)) * time.Millisecond)
			}
		}(worker)
	}
	churnWg.Wait()

	// Every closed socket has a replacement for the same email; converge on the
	// expected unique-email count.
	waitFor(t, 5*time.Second, func() bool { return srv.Presence.Count() == emailCount },
		"registry should converge back to 20 emails after churn")
	if rec.duplicateSnapshots() != 0 {
		t.Fatalf("duplicate emails in roster snapshots during churn: %d", rec.duplicateSnapshots())
	}
	t.Logf("phase 2 OK: churn converged, duplicate snapshots=%d", rec.duplicateSnapshots())

	// Phase 3: a dedicated ordered monitor plus a single-connection email. The
	// email must disappear from the monitor's ordered roster within 2s.
	monRec := newRosterRecorder()
	monitor := dialRecorded(t, srv, "monitor-uid", "monitor@example.test", monRec)
	lonely := dialRecorded(t, srv, "lonely-uid", "lonely@example.test", monRec)
	waitFor(t, 2*time.Second, func() bool { return srv.Presence.Has("lonely@example.test") },
		"lonely email should be present after connect")
	waitFor(t, 2*time.Second, func() bool {
		return containsString(monRec.lastSnapshot(), "lonely@example.test")
	}, "monitor should see lonely in roster")

	removalStart := time.Now()
	if err := lonely.Close(); err != nil {
		t.Fatalf("close lonely: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return !srv.Presence.Has("lonely@example.test") },
		"lonely email must be removed from registry within 2s")
	removalLatency := time.Since(removalStart)
	t.Logf("phase 3 OK: single-connection email removed in %s (bound 2s)", removalLatency)
	if removalLatency > 2*time.Second {
		t.Fatalf("removal latency %s exceeds 2s bound", removalLatency)
	}
	waitFor(t, 2*time.Second, func() bool {
		return !containsString(monRec.lastSnapshot(), "lonely@example.test")
	}, "monitor's ordered roster should drop the disconnected email within 2s")
	_ = monitor

	// Phase 4: reference counting — 3 connections for one email; closing two
	// must keep it online; closing the last removes it.
	m1 := dialRecorded(t, srv, "multi-1", "multi@example.test", rec)
	m2 := dialRecorded(t, srv, "multi-2", "multi@example.test", rec)
	m3 := dialRecorded(t, srv, "multi-3", "multi@example.test", rec)
	waitFor(t, 2*time.Second, func() bool { return srv.Presence.ConnectionCount("multi@example.test") == 3 },
		"three connections registered for multi email")
	_ = m1.Close()
	_ = m2.Close()
	time.Sleep(300 * time.Millisecond)
	if !srv.Presence.Has("multi@example.test") {
		t.Fatal("email with one remaining connection must stay in roster")
	}
	_ = m3.Close()
	waitFor(t, 2*time.Second, func() bool { return !srv.Presence.Has("multi@example.test") },
		"last multi connection disconnect must remove email within 2s")

	// Phase 5 (A6): reconnect with the SAME identity after removal restores the
	// roster entry and room membership; a probe message in the re-joined room
	// is delivered exactly once to the reconnected socket and to a witness.
	const reconnectEmail = "lonely@example.test"
	reconnected := dialRecorded(t, srv, "lonely-uid", reconnectEmail, rec)
	witnessRec := newRosterRecorder()
	witness := dialRecorded(t, srv, "witness-uid", "witness@example.test", witnessRec)

	roomID := uuid.NewString()
	if err := reconnected.Emit("joinRoom", roomID); err != nil {
		t.Fatalf("reconnect joinRoom: %v", err)
	}
	if err := witness.Emit("joinRoom", roomID); err != nil {
		t.Fatalf("witness joinRoom: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool { return srv.Presence.Has(reconnectEmail) },
		"reconnected email must be back in roster")
	time.Sleep(300 * time.Millisecond) // let room joins settle server-side

	probeID := uuid.NewString()
	payload := map[string]any{
		"room_id":         roomID,
		"message_content": "reconnect probe",
		"user_email":      "witness@example.test",
		"message_type":    "text",
		"message_id":      probeID,
	}
	if _, err := reconnected.EmitAck("sendMessage", payload, 5*time.Second); err != nil {
		t.Fatalf("probe send after reconnect: %v", err)
	}
	waitFor(t, 3*time.Second, func() bool { return witnessRec.messageCount(probeID) == 1 },
		"witness must receive the probe exactly once after reconnect")
	waitFor(t, 3*time.Second, func() bool { return rec.messageCount(probeID) == 1 },
		"reconnected sender must receive its own room broadcast exactly once")
	t.Logf("phase 5 OK: reconnect restored presence and room delivery (probe %s delivered once)", probeID)

	if rec.duplicateSnapshots() != 0 || monRec.duplicateSnapshots() != 0 {
		t.Fatalf("duplicate emails appeared in roster snapshots: shared=%d monitor=%d",
			rec.duplicateSnapshots(), monRec.duplicateSnapshots())
	}
	t.Logf("TestOnlineRoster PASSED: shared roster events=%d monitor events=%d",
		atomic.LoadInt64(&rec.rosterEvents), atomic.LoadInt64(&monRec.rosterEvents))
}

func containsString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}
