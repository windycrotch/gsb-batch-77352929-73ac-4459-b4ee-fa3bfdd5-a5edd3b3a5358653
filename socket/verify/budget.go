package verify

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// BudgetConfig parameterises the broadcast latency budget scenario.
type BudgetConfig struct {
	// BaseURL of the verification server (in-process harness URL or standalone).
	BaseURL string
	// Namespace, normally "/chat".
	Namespace string
	// Conns is the number of concurrent Socket.IO connections (= room members).
	Conns int
	// RatePerConn is the number of messages each connection submits per second.
	RatePerConn float64
	// Duration is the steady-state send phase length.
	Duration time.Duration
	// Drain is how long to wait after the send phase for in-flight deliveries.
	Drain time.Duration
	// RoomID is the shared room all clients join (empty -> fixed test room).
	RoomID string
	// EmailPrefix builds distinct identities: <prefix>-<i>@budget.test.
	EmailPrefix string
	// OnLog, if set, receives progress lines in printf style.
	OnLog func(format string, args ...any)
}

// BudgetReport contains the measured latency distribution and invariants.
type BudgetReport struct {
	Conns          int
	RatePerConn    float64
	Duration       time.Duration
	MessagesSent   int64
	ExpectedDeliv  int64
	FullFanoutMsgs int64 // messages that reached every connection
	MissingDeliv   int64 // expected arrivals - actual arrivals
	DuplicateDeliv int64 // extra arrivals beyond one per client per message
	RosterViolations int64
	Latencies      []time.Duration // per-message time until the last recipient
	P50            time.Duration
	P95            time.Duration
	P99            time.Duration
	Max            time.Duration
	ClientRSSStart uint64
	ClientRSSEnd   uint64
}

func (r *BudgetReport) quantile(q float64) time.Duration {
	if len(r.Latencies) == 0 {
		return 0
	}
	idx := int(float64(len(r.Latencies))*q + 0.999)
	if idx < 1 {
		idx = 1
	}
	if idx > len(r.Latencies) {
		idx = len(r.Latencies)
	}
	return r.Latencies[idx-1]
}

// ReportLine renders the key measurements as a single grep-able line.
func (r *BudgetReport) ReportLine() string {
	return fmt.Sprintf(
		"BUDGET_REPORT conns=%d rate_per_conn=%.1f duration=%s sent=%d full_fanout=%d missing=%d duplicate=%d roster_violations=%d p50=%s p95=%s p99=%s max=%s client_rss_delta=%dMB",
		r.Conns, r.RatePerConn, r.Duration, r.MessagesSent, r.FullFanoutMsgs,
		r.MissingDeliv, r.DuplicateDeliv, r.RosterViolations,
		formatDur(r.P50), formatDur(r.P95), formatDur(r.P99), formatDur(r.Max),
		mbDelta(r.ClientRSSStart, r.ClientRSSEnd),
	)
}

func formatDur(d time.Duration) string {
	if d < time.Millisecond {
		return fmt.Sprintf("%.2fus", float64(d)/float64(time.Microsecond))
	}
	return fmt.Sprintf("%.2fms", float64(d)/float64(time.Millisecond))
}

func mbDelta(start, end uint64) int64 {
	if end <= start {
		return -int64((start-end)/(1024*1024))
	}
	return int64((end - start) / (1024 * 1024))
}

type latencySample struct {
	submit time.Time
	arrivals int64
	last    time.Time
}

type budgetCollector struct {
	mu       sync.Mutex
	samples  map[string]*latencySample
	latencies []time.Duration
	duplicate int64
	rosterBad int64
	seenArrival map[string]map[int]struct{} // message_id -> client index set
}

func newBudgetCollector() *budgetCollector {
	return &budgetCollector{
		samples:     make(map[string]*latencySample),
		seenArrival: make(map[string]map[int]struct{}),
	}
}

func (c *budgetCollector) markSubmit(id string, at time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.samples[id] = &latencySample{submit: at}
}

// recordRecv records one delivery to clientIndex for messageID. It returns the
// per-message fan-out latency once the last expected recipient has arrived.
func (c *budgetCollector) recordRecv(messageID string, clientIndex int, at time.Time, expected int) (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	seen, ok := c.seenArrival[messageID]
	if !ok {
		seen = make(map[int]struct{})
		c.seenArrival[messageID] = seen
	}
	if _, dup := seen[clientIndex]; dup {
		c.duplicate++
	}
	seen[clientIndex] = struct{}{}

	sample, ok := c.samples[messageID]
	if !ok {
		// Receipt for a message whose submit we did not record (should not
		// happen in this harness); ignore for latency but keep counting.
		return 0, false
	}
	sample.arrivals++
	sample.last = at
	if int(sample.arrivals) == expected {
		lat := sample.last.Sub(sample.submit)
		c.latencies = append(c.latencies, lat)
		return lat, true
	}
	return 0, false
}

func (c *budgetCollector) checkRoster(list []string) {
	seen := make(map[string]struct{}, len(list))
	for _, email := range list {
		if _, ok := seen[email]; ok {
			atomic.AddInt64(&c.rosterBad, 1)
			return
		}
		seen[email] = struct{}{}
	}
}

func (c *budgetCollector) finalize(expectedConns int, drainDeadline time.Time) {
	// Wait until every sample has the full arrival count or the drain deadline.
	for time.Now().Before(drainDeadline) {
		c.mu.Lock()
		complete := 0
		for _, s := range c.samples {
			if int(s.arrivals) >= expectedConns {
				complete++
			}
		}
		total := len(c.samples)
		c.mu.Unlock()
		if total > 0 && complete == total {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (c *budgetCollector) report(cfg BudgetConfig) *BudgetReport {
	c.mu.Lock()
	latencies := append([]time.Duration(nil), c.latencies...)
	missing := int64(0)
	full := int64(0)
	for _, s := range c.samples {
		if int(s.arrivals) >= cfg.Conns {
			full++
		} else {
			missing += int64(cfg.Conns) - s.arrivals
		}
	}
	dup := atomic.LoadInt64(&c.duplicate)
	rosterBad := atomic.LoadInt64(&c.rosterBad)
	c.mu.Unlock()

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	r := &BudgetReport{
		Conns:            cfg.Conns,
		RatePerConn:      cfg.RatePerConn,
		Duration:         cfg.Duration,
		MessagesSent:     int64(len(c.samples)),
		ExpectedDeliv:    int64(cfg.Conns) * int64(len(c.samples)),
		FullFanoutMsgs:   full,
		MissingDeliv:     missing,
		DuplicateDeliv:   dup,
		RosterViolations: rosterBad,
		Latencies:        latencies,
	}
	if len(latencies) > 0 {
		r.P50 = quantileDuration(latencies, 0.50)
		r.P95 = quantileDuration(latencies, 0.95)
		r.P99 = quantileDuration(latencies, 0.99)
		r.Max = latencies[len(latencies)-1]
	}
	return r
}

func quantileDuration(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted))*q + 0.999)
	if idx < 1 {
		idx = 1
	}
	if idx > len(sorted) {
		idx = len(sorted)
	}
	return sorted[idx-1]
}

// RunBudget opens Conns real Socket.IO connections, joins them all to one room,
// drives RatePerConn messages per connection for Duration and measures the
// submit-to-last-recipient fan-out latency for every message.
func RunBudget(ctx context.Context, cfg BudgetConfig) (*BudgetReport, error) {
	if cfg.Conns <= 0 {
		cfg.Conns = 200
	}
	if cfg.RatePerConn <= 0 {
		cfg.RatePerConn = 5
	}
	if cfg.Duration <= 0 {
		cfg.Duration = 12 * time.Second
	}
	if cfg.Drain <= 0 {
		cfg.Drain = 5 * time.Second
	}
	if cfg.RoomID == "" {
		cfg.RoomID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	}
	if cfg.EmailPrefix == "" {
		cfg.EmailPrefix = "load"
	}
	logf := cfg.OnLog
	if logf == nil {
		logf = func(string, ...any) {}
	}

	col := newBudgetCollector()
	clients := make([]*Client, cfg.Conns)
	clientRSSStart := processRSS()

	// Connect all clients with bounded handshake concurrency (avoids a 200-way
	// upgrade storm on a shared host) and retries for transient scheduling
	// stalls. Steady state still has all Conns live in the same room.
	const dialConcurrency = 32
	dialSem := make(chan struct{}, dialConcurrency)
	var connectWg sync.WaitGroup
	connectErr := make(chan error, cfg.Conns)
	for i := 0; i < cfg.Conns; i++ {
		connectWg.Add(1)
		go func(i int) {
			defer connectWg.Done()
			dialSem <- struct{}{}
			defer func() { <-dialSem }()
			email := fmt.Sprintf("%s-%03d@budget.test", cfg.EmailPrefix, i)
			idx := i
			c, err := DialClientRetry(ClientConfig{
				BaseURL:   cfg.BaseURL,
				Namespace: cfg.Namespace,
				UID:       fmt.Sprintf("uid-%03d", i),
				Email:     email,
				OnEvent: func(name string, args []any) {
					switch name {
					case "onlineUsers":
						if len(args) == 1 {
							if list, ok := args[0].([]any); ok {
								emails := make([]string, 0, len(list))
								for _, v := range list {
									if s, ok := v.(string); ok {
										emails = append(emails, s)
									}
								}
								col.checkRoster(emails)
							}
						}
					case "new_message":
						if len(args) < 1 {
							return
						}
						env, ok := args[0].(map[string]any)
						if !ok {
							return
						}
						data, _ := env["data"].(map[string]any)
						if data == nil {
							data = env // tolerate raw message payloads
						}
						id, _ := data["message_id"].(string)
						if id == "" {
							return
						}
						_, _ = col.recordRecv(id, idx, time.Now(), cfg.Conns)
					}
				},
			}, 30*time.Second, 3)
			if err != nil {
				connectErr <- fmt.Errorf("client %d (%s): %w", i, email, err)
				return
			}
			if err := c.Emit("joinRoom", cfg.RoomID); err != nil {
				connectErr <- fmt.Errorf("join %d: %w", i, err)
				_ = c.Close()
				return
			}
			clients[i] = c
		}(i)
	}
	connectWg.Wait()
	close(connectErr)
	for err := range connectErr {
		for _, c := range clients {
			if c != nil {
				_ = c.Close()
			}
		}
		return nil, err
	}

	// Give the room joins a moment to be processed server-side.
	time.Sleep(500 * time.Millisecond)

	clientRSSEnd := processRSS() // client-process RSS only meaningful in cmd/loadgen? (same process here)
	_ = clientRSSEnd

	logf(fmt.Sprintf("connected %d clients to room %s; starting %s send phase at %.1f msg/s/conn",
		cfg.Conns, cfg.RoomID, cfg.Duration, cfg.RatePerConn))

	// Send phase: one ticker per client, staggered phases for a steady rate.
	sendCtx, cancel := context.WithTimeout(ctx, cfg.Duration)
	defer cancel()
	var sendWg sync.WaitGroup
	interval := time.Duration(float64(time.Second) / cfg.RatePerConn)
	for i := 0; i < cfg.Conns; i++ {
		sendWg.Add(1)
		go func(i int, c *Client) {
			defer sendWg.Done()
			// Stagger start phases so the aggregate rate is smooth rather
			// than 200 synchronized bursts.
			offset := time.Duration(i%200) * interval / 200
			if offset > 0 {
				t := time.NewTimer(offset)
				select {
				case <-t.C:
				case <-sendCtx.Done():
					t.Stop()
					return
				}
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			seq := 0
			for {
				select {
				case <-sendCtx.Done():
					return
				case <-ticker.C:
					seq++
					msgID := uuid.NewString()
					payload := map[string]any{
						"room_id":         cfg.RoomID,
						"message_content": fmt.Sprintf("budget-%d-%d", i, seq),
						"user_email":      fmt.Sprintf("%s-receiver@budget.test", cfg.EmailPrefix),
						"message_type":    "text",
						"message_id":      msgID,
					}
					col.markSubmit(msgID, time.Now())
					// Fire-and-forget at the exact rated pace: waiting for the
					// server ack (which is sent only after the full room
					// fan-out) would serialize each sender on broadcast
					// latency and understate the offered rate. The broadcast
					// arrivals themselves are the delivery signal. The server
					// tolerates no-ack events (nil-safe response path).
					if err := c.Emit("sendMessage", payload); err != nil {
						// A write failure means this client connection is gone;
						// the missing arrivals are counted by the collector.
						_ = err
					}
				}
			}
		}(i, clients[i])
	}
	sendWg.Wait()

	logf("send phase complete; draining deliveries for %s", cfg.Drain)
	drainDeadline := time.Now().Add(cfg.Drain)
	col.finalize(cfg.Conns, drainDeadline)

	// Close all clients (graceful disconnects).
	for _, c := range clients {
		_ = c.Close()
	}
	// Allow server disconnect processing to settle.
	time.Sleep(300 * time.Millisecond)

	report := col.report(cfg)
	report.ClientRSSStart = clientRSSStart
	report.ClientRSSEnd = processRSS()
	logf(report.ReportLine())
	return report, nil
}
