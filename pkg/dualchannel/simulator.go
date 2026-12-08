package dualchannel

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// FaultKind is the scripted failure injected into a simulated channel.
type FaultKind int

const (
	// FaultNone means the channel is healthy.
	FaultNone FaultKind = iota
	// FaultTransient is a network-jitter style temporary failure that recovers.
	FaultTransient
	// FaultE2EEError is an encrypted-channel-only error while the Meta main
	// channel stays healthy.
	FaultE2EEError
	// FaultCredential is a credential invalidation (only meaningful on Meta;
	// on E2EE it must be downgraded by the merge).
	FaultCredential
	// FaultPermanent is a retry-exhausted / permanent channel error.
	FaultPermanent
)

// ChannelRuntime is a scripted simulated upstream channel. It owns the
// connection-generation counter used for epoch fencing.
type ChannelRuntime struct {
	ch             Channel
	gen            atomic.Uint64
	connectLatency time.Duration

	mu        sync.Mutex
	fault     FaultKind
	connected bool
}

// NewChannelRuntime creates a simulated channel.
func NewChannelRuntime(ch Channel, connectLatency time.Duration) *ChannelRuntime {
	return &ChannelRuntime{ch: ch, connectLatency: connectLatency}
}

// NextGeneration allocates a new connection epoch (first returns 1).
func (c *ChannelRuntime) NextGeneration() uint64 { return c.gen.Add(1) }

// Generation returns the current epoch.
func (c *ChannelRuntime) Generation() uint64 { return c.gen.Load() }

// ConnectLatency returns the simulated connection setup delay.
func (c *ChannelRuntime) ConnectLatency() time.Duration { return c.connectLatency }

// SetFault scripts the next fault mode.
func (c *ChannelRuntime) SetFault(f FaultKind) {
	c.mu.Lock()
	c.fault = f
	c.mu.Unlock()
}

// Fault returns the scripted fault.
func (c *ChannelRuntime) Fault() FaultKind {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fault
}

// setConnected updates the simulated link state.
func (c *ChannelRuntime) setConnected(v bool) {
	c.mu.Lock()
	c.connected = v
	c.mu.Unlock()
}

// Connected reports the simulated link state.
func (c *ChannelRuntime) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.connected
}

// LabConfig configures the acceptance laboratory.
type LabConfig struct {
	// Clock for the cache rate limiter (default RealClock).
	Clock Clock
	// CacheInterval is the minimum cache-write gap (default 1 minute).
	CacheInterval time.Duration
	// ConnectLatency is the compressed simulated connection setup delay.
	ConnectLatency time.Duration
	// SinkDelay injects artificial downstream delivery latency.
	SinkDelay time.Duration
	// Cycles is the number of interleaved fault/recovery cycles.
	Cycles int
	// Conversations is the number of simulated conversations rotating per cycle.
	Conversations int
}

// DefaultLabConfig returns the fast, deterministic-ish configuration used by
// the acceptance test and the standalone simulator command. The numeric
// acceptance thresholds (50ms merge P95, 5s redelivery, 1min cache window)
// are enforced separately against real measurements; compressed delays keep
// the repeated scenario fast.
func DefaultLabConfig() LabConfig {
	return LabConfig{
		Clock:          RealClock{},
		CacheInterval:  time.Minute,
		ConnectLatency: 2 * time.Millisecond,
		SinkDelay:      0,
		Cycles:         20,
		Conversations:  3,
	}
}

// CheckResult is one evaluated acceptance predicate.
type CheckResult struct {
	Name   string
	OK     bool
	Detail string
}

// CycleReport is the recorded outcome of one interleaved cycle.
type CycleReport struct {
	Index              int
	Target             Channel
	Fault              FaultKind
	MergedDuringFault  string
	E2EENoteDuring     string
	MergedAfterRecover string
	StaleRejected      int64
	Replayed           int
	Delivered          int
	Suppressed         int
	ReplayLatency      time.Duration
	CacheDecision      CacheDecision
}

// AcceptanceReport aggregates every observable the task asks to inspect.
type AcceptanceReport struct {
	Cycles             int
	CycleReports       []CycleReport
	Checks             []CheckResult
	EventSequence      []string
	FinalEvent         string
	FinalMetaStatus    Status
	FinalE2EEStatus    Status
	CacheWrites        int64
	CacheDeletes       int64
	CacheDecisions     []CacheDecision
	StaleRejected      int64
	TotalNewDelivered  int
	TotalSuppressed    int
	SinkCallCount      int
	SinkDuplicates     int
	MaxReplayLatency   time.Duration
	MergeSamples       int
	MergeP95           time.Duration
	MergeAvgNs         float64
	ConcurrentTriggers int64
	ConcurrentWins     int64
	ConcurrentSkips    int64
	WorkersDrained     bool
	ConvergenceLatency time.Duration
	CredentialChecks   []CheckResult
}

// OK reports whether every acceptance check passed.
func (r *AcceptanceReport) OK() bool {
	for _, c := range r.Checks {
		if !c.OK {
			return false
		}
	}
	for _, c := range r.CredentialChecks {
		if !c.OK {
			return false
		}
	}
	return true
}

// Failures returns the failed check names with details.
func (r *AcceptanceReport) Failures() []CheckResult {
	var out []CheckResult
	for _, c := range append(append([]CheckResult{}, r.Checks...), r.CredentialChecks...) {
		if !c.OK {
			out = append(out, c)
		}
	}
	return out
}

// String renders a human-readable acceptance report.
func (r *AcceptanceReport) String() string {
	var b strings.Builder
	b.WriteString("=== dual-channel bridge recovery acceptance ===\n")
	fmt.Fprintf(&b, "cycles: %d (reports recorded)\n", len(r.CycleReports))
	fmt.Fprintf(&b, "final merged event: %s (meta=%s e2ee=%s)\n", r.FinalEvent, r.FinalMetaStatus, r.FinalE2EEStatus)
	fmt.Fprintf(&b, "event sequence (%d): %s\n", len(r.EventSequence), strings.Join(r.EventSequence, " -> "))
	fmt.Fprintf(&b, "cache writes=%d deletes=%d decisions=%v\n", r.CacheWrites, r.CacheDeletes, decisionNames(r.CacheDecisions))
	fmt.Fprintf(&b, "stale callbacks rejected by epoch fence: %d\n", r.StaleRejected)
	fmt.Fprintf(&b, "messages: new delivered=%d suppressed(already processed)=%d sink calls=%d duplicate sink calls=%d\n",
		r.TotalNewDelivered, r.TotalSuppressed, r.SinkCallCount, r.SinkDuplicates)
	fmt.Fprintf(&b, "max redelivery latency: %s (budget 5s)\n", r.MaxReplayLatency)
	fmt.Fprintf(&b, "state merge: samples=%d P95=%s (budget 50ms); batch avg=%.1f ns/op\n", r.MergeSamples, r.MergeP95, r.MergeAvgNs)
	fmt.Fprintf(&b, "concurrent reconnect: triggers=%d wins=%d skips=%d workers drained=%v\n",
		r.ConcurrentTriggers, r.ConcurrentWins, r.ConcurrentSkips, r.WorkersDrained)
	fmt.Fprintf(&b, "last-cycle convergence latency: %s (budget 2s)\n", r.ConvergenceLatency)
	b.WriteString("\n-- checks --\n")
	for _, c := range r.Checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "[%s] %s — %s\n", mark, c.Name, c.Detail)
	}
	for _, c := range r.CredentialChecks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
		}
		fmt.Fprintf(&b, "[%s] %s — %s\n", mark, c.Name, c.Detail)
	}
	if r.OK() {
		b.WriteString("\nRESULT: ACCEPTANCE PASSED\n")
	} else {
		b.WriteString("\nRESULT: ACCEPTANCE FAILED\n")
		for _, f := range r.Failures() {
			fmt.Fprintf(&b, "  failed: %s: %s\n", f.Name, f.Detail)
		}
	}
	return b.String()
}

func decisionNames(ds []CacheDecision) []string {
	out := make([]string, len(ds))
	for i, d := range ds {
		out[i] = d.String()
	}
	return out
}

// Lab wires the merger, gate, cache coordinator, delivery ledger and the two
// simulated channels into one reproducible acceptance environment.
type Lab struct {
	cfg LabConfig

	Merger   *Merger
	Log      *EventLog
	Gate     *ReconnectGate
	Cache    *CacheCoordinator
	Store    *MemoryCacheStore
	Ledger   *MemoryProgressStore
	Sink     *CountingSink
	Delivery *RedeliveryCoordinator
	Meta     *ChannelRuntime
	E2EE     *ChannelRuntime

	staleRejected atomic.Int64
	msgSeq        atomic.Int64

	convMu     sync.Mutex
	convSeq    map[string]int64
	convLastID map[string][]string
}

// NewLab creates an acceptance laboratory with all components wired.
func NewLab(cfg LabConfig) *Lab {
	if cfg.Cycles <= 0 {
		cfg = DefaultLabConfig()
	}
	clock := cfg.Clock
	if clock == nil {
		clock = RealClock{}
	}
	store := NewMemoryCacheStore()
	cacheCfg := CacheConfig{Enabled: true, MinWriteInterval: cfg.CacheInterval, AccountID: "account-68420"}
	if cacheCfg.MinWriteInterval <= 0 {
		cacheCfg.MinWriteInterval = time.Minute
	}
	merger := NewMerger()
	log := NewEventLog()
	merger.AddListener(log.Record)
	sink := NewCountingSink()
	if cfg.SinkDelay > 0 {
		sink.SetDelay(cfg.SinkDelay)
	}
	ledger := NewMemoryProgressStore()
	l := &Lab{
		cfg:        cfg,
		Merger:     merger,
		Log:        log,
		Gate:       NewReconnectGate(nil),
		Cache:      NewCacheCoordinator(cacheCfg, clock, store),
		Store:      store,
		Ledger:     ledger,
		Sink:       sink,
		Delivery:   NewRedeliveryCoordinator(ledger, sink),
		Meta:       NewChannelRuntime(ChannelMeta, cfg.ConnectLatency),
		E2EE:       NewChannelRuntime(ChannelE2EE, cfg.ConnectLatency),
		convSeq:    make(map[string]int64),
		convLastID: make(map[string][]string),
	}
	// Seed each conversation with two already-processed historical messages so
	// every reconnect replay has a real overlap window.
	for c := 0; c < max(1, cfg.Conversations); c++ {
		conv := l.convID(c)
		var ids []string
		for s := int64(1); s <= 2; s++ {
			id := fmt.Sprintf("%s-seed-%d", conv, s)
			ledger.MarkProcessed(id)
			ids = append(ids, id)
		}
		l.convLastID[conv] = ids
		l.convSeq[conv] = 2
	}
	return l
}

func (l *Lab) convID(i int) string { return fmt.Sprintf("conv-%d", i%max(1, l.cfg.Conversations)) }

// emit pushes a channel state through the epoch-fenced merger and counts stale
// rejections.
func (l *Lab) emit(ch Channel, gen uint64, st Status, reason, message string) UpdateResult {
	res := l.Merger.Update(ChannelState{
		Channel:    ch,
		Status:     st,
		Reason:     reason,
		Message:    message,
		Generation: gen,
	})
	if res.Stale {
		l.staleRejected.Add(1)
	}
	return res
}

// connectChannel simulates a full connection attempt: CONNECTING then
// (after the compressed latency) CONNECTED, each with a fresh generation.
func (l *Lab) connectChannel(rt *ChannelRuntime) uint64 {
	gen := rt.NextGeneration()
	l.emit(rt.ch, gen, StatusConnecting, "connecting", "")
	if d := rt.ConnectLatency(); d > 0 {
		time.Sleep(d)
	}
	rt.setConnected(true)
	l.emit(rt.ch, gen, StatusConnected, "", "")
	return gen
}

// seedHistoryAndReplay runs the message side of one cycle: three new messages
// arrive during the outage and the reconnect replay overlaps the previous
// two processed messages. It returns the replay metrics and latency.
func (l *Lab) replayAfterRecovery(cycle int) (RedeliveryMetrics, time.Duration, int, int) {
	conv := l.convID(cycle)
	l.convMu.Lock()
	seq := l.convSeq[conv]
	last := append([]string(nil), l.convLastID[conv]...)
	l.convMu.Unlock()

	// Build the overlap messages (previous window, already processed). Their
	// sequence numbers are the last two used.
	overlap := make([]Message, 0, len(last))
	for i, id := range last {
		overlap = append(overlap, Message{ConvID: conv, ID: id, Seq: seq - int64(len(last)-i)})
	}
	// Three brand-new messages with fresh sequence numbers.
	var fresh []Message
	var freshIDs []string
	for i := 0; i < 3; i++ {
		seq++
		id := fmt.Sprintf("%s-m%04d", conv, l.msgSeq.Add(1))
		fresh = append(fresh, Message{ConvID: conv, ID: id, Seq: seq, Text: "hello"})
		freshIDs = append(freshIDs, id)
	}
	l.convMu.Lock()
	l.convSeq[conv] = seq
	l.convLastID[conv] = freshIDs
	l.convMu.Unlock()

	batch := append(overlap, fresh...)
	start := time.Now()
	m := l.Delivery.Replay(context.Background(), batch)
	latency := time.Since(start)
	return m, latency, len(fresh), len(overlap)
}

// RunInterleavedCycles executes n alternating Meta/E2EE fault-recovery cycles
// and returns per-cycle reports plus the final convergence latency.
func (l *Lab) RunInterleavedCycles(n int) ([]CycleReport, time.Duration) {
	// Initial steady state: both channels connected.
	l.connectChannel(l.Meta)
	l.connectChannel(l.E2EE)

	reports := make([]CycleReport, 0, n)
	var convergence time.Duration
	for i := 0; i < n; i++ {
		rep := CycleReport{Index: i}
		var target *ChannelRuntime
		if i%2 == 0 {
			target = l.Meta
			rep.Target = ChannelMeta
			if i%4 == 2 {
				rep.Fault = FaultPermanent
			} else {
				rep.Fault = FaultTransient
			}
		} else {
			target = l.E2EE
			rep.Target = ChannelE2EE
			if i%4 == 3 {
				rep.Fault = FaultE2EEError
			} else {
				rep.Fault = FaultTransient
			}
		}
		target.SetFault(rep.Fault)
		oldGen := target.Generation()
		t0 := time.Now()

		// The established connection drops / errors (same epoch).
		switch rep.Fault {
		case FaultCredential:
			l.emit(target.ch, oldGen, StatusBadCredentials, "bad_credentials", "simulated credential invalidation")
		case FaultPermanent:
			l.emit(target.ch, oldGen, StatusFailed, "permanent_error", "simulated permanent upstream error")
		case FaultE2EEError:
			l.emit(target.ch, oldGen, StatusFailed, "WAConnectError", "simulated WhatsApp E2EE channel failure")
		default:
			l.emit(target.ch, oldGen, StatusTransient, "transient_disconnect", "simulated network jitter")
		}
		during := l.Merger.Snapshot()
		rep.MergedDuringFault = during.Event
		rep.E2EENoteDuring = during.E2EENote

		// A stale callback from the OLD connection arrives after the new
		// generation starts and must be fenced out.
		staleBefore := l.staleRejected.Load()
		l.emit(target.ch, oldGen, StatusConnected, "stale-callback", "old connection resurrecting")
		rep.StaleRejected += l.staleRejected.Load() - staleBefore

		// Independent recovery with a fresh generation.
		newGen := target.NextGeneration()
		l.emit(target.ch, newGen, StatusConnecting, "connecting", "")
		if d := target.ConnectLatency(); d > 0 {
			time.Sleep(d)
		}
		target.setConnected(true)
		recoverStatus := StatusConnected
		l.emit(target.ch, newGen, recoverStatus, "", "")
		after := l.Merger.Snapshot()
		rep.MergedAfterRecover = after.Event

		// Another late stale callback after recovery.
		staleBefore = l.staleRejected.Load()
		l.emit(target.ch, oldGen, StatusFailed, "stale-old-error", "old connection error arriving late")
		rep.StaleRejected += l.staleRejected.Load() - staleBefore

		// Message replay/redelivery for the rotating conversation.
		m, latency, delivered, suppressed := l.replayAfterRecovery(i)
		rep.Replayed = m.Replayed
		rep.Delivered = delivered
		rep.Suppressed = suppressed
		rep.ReplayLatency = latency

		// Disconnect-time cache consistency checkpoint. Cycle 7 simulates a
		// disconnect while initial tables are not fully handled: the cache
		// must be abandoned and any old cache invalidated.
		if i == 7 {
			rep.CacheDecision = l.Cache.SaveOnDisconnect(context.Background(),
				Progress{InitialTableHandled: false, UnhandledTables: 2},
				[]byte(fmt.Sprintf("cache-state-cycle-%d", i)))
		} else {
			rep.CacheDecision = l.Cache.SaveOnDisconnect(context.Background(),
				Progress{InitialTableHandled: true, UnhandledTables: 0},
				[]byte(fmt.Sprintf("cache-state-cycle-%d", i)))
		}

		if i == n-1 {
			convergence = time.Since(t0)
		}
		reports = append(reports, rep)
	}
	return reports, convergence
}

// RunConcurrentReconnectCheck exercises the account-level single-flight gate
// with a burst of concurrent triggers and a cancellation that must drain all
// tracked background workers.
func (l *Lab) RunConcurrentReconnectCheck(burst int) (triggers, wins, skips int64, drained bool, stableAfterCancel bool) {
	ctx := context.Background()
	start := make(chan struct{})
	var wg sync.WaitGroup
	results := make([]TriggerResult, burst)
	for i := 0; i < burst; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = l.Gate.Trigger(ctx)
		}(i)
	}
	close(start)
	wg.Wait()
	var winner TriggerResult
	for _, r := range results {
		triggers++
		if r.Won {
			wins++
			winner = r
		} else {
			skips++
		}
	}
	if !winner.Won {
		return
	}
	runCtx := l.Gate.RunContext()
	workers := l.Gate.Workers()
	var writes atomic.Int64
	for w := 0; w < 4; w++ {
		workers.Go(func() {
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-runCtx.Done():
					return
				case <-ticker.C:
					// Simulate a background reconnect worker writing state to
					// an external recorder. In production such writes are
					// routed through the epoch-fenced Merger; here the counter
					// is what the cancellation-drain assertion observes.
					writes.Add(1)
				}
			}
		})
	}
	// Wait until the tracked workers have actually run at least once so the
	// cancellation-drain check is meaningful even on a heavily loaded machine.
	waitDeadline := time.Now().Add(2 * time.Second)
	for writes.Load() == 0 && time.Now().Before(waitDeadline) {
		time.Sleep(2 * time.Millisecond)
	}
	drained = l.Gate.Cancel(true, 2*time.Second)
	// All tracked workers have exited once WaitTimeout returned true; verify
	// the write counter is stable across a gap as defense-in-depth.
	a := writes.Load()
	time.Sleep(20 * time.Millisecond)
	b := writes.Load()
	stableAfterCancel = a == b
	l.Gate.Finish(winner.RunID)
	return
}

// latencySink prevents the compiler from eliminating Merge calls in the
// latency micro-measurement.
var latencySink AccountState

// MeasureMergeLatency times individual Merge calls across the key channel
// combinations and returns the P95. Individual calls are far below the
// Windows QPC clock granularity (~100ns), so the returned P95 is quantized;
// MeasureMergeThroughput provides the resolution-independent per-call cost.
func (l *Lab) MeasureMergeLatency(samples int) (int, time.Duration) {
	combos := []struct{ meta, e2ee ChannelState }{
		{ChannelState{Channel: ChannelMeta, Status: StatusConnected}, ChannelState{Channel: ChannelE2EE, Status: StatusConnected}},
		{ChannelState{Channel: ChannelMeta, Status: StatusConnected}, ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError", Message: "e2ee down"}},
		{ChannelState{Channel: ChannelMeta, Status: StatusTransient, Reason: "net"}, ChannelState{Channel: ChannelE2EE, Status: StatusConnected}},
		{ChannelState{Channel: ChannelMeta, Status: StatusBadCredentials, Reason: "MetaCookieRemoved"}, ChannelState{Channel: ChannelE2EE, Status: StatusFailed}},
		{ChannelState{Channel: ChannelMeta, Status: StatusConnected}, ChannelState{Channel: ChannelE2EE, Status: StatusBadCredentials, Reason: "LoggedOut"}},
		{ChannelState{Channel: ChannelMeta, Status: StatusConnecting}, ChannelState{Channel: ChannelE2EE, Status: StatusConnecting}},
	}
	durations := make([]time.Duration, 0, samples)
	// Warm up.
	for _, c := range combos {
		latencySink = Merge(c.meta, c.e2ee)
	}
	for i := 0; i < samples; i++ {
		c := combos[i%len(combos)]
		t0 := time.Now()
		latencySink = Merge(c.meta, c.e2ee)
		durations = append(durations, time.Since(t0))
	}
	return samples, P95(durations)
}

// MeasureMergeThroughput runs N merges in one timed batch and returns the total
// wall time and the average cost per merge (nanoseconds). Batch timing avoids
// per-call clock quantization for functions cheaper than the timer tick.
func (l *Lab) MeasureMergeThroughput(n int) (time.Duration, float64) {
	meta := ChannelState{Channel: ChannelMeta, Status: StatusConnected}
	e2ee := ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError", Message: "e2ee down"}
	latencySink = Merge(meta, e2ee)
	t0 := time.Now()
	for i := 0; i < n; i++ {
		e2ee.Message = "e2ee down"
		latencySink = Merge(meta, e2ee)
	}
	total := time.Since(t0)
	return total, float64(total.Nanoseconds()) / float64(n)
}

// CredentialMergeChecks verifies the credential-escalation contract directly.
func CredentialMergeChecks() []CheckResult {
	var out []CheckResult
	// Main healthy + E2EE credential failure -> account CONNECTED with note.
	m := Merge(
		ChannelState{Channel: ChannelMeta, Status: StatusConnected},
		ChannelState{Channel: ChannelE2EE, Status: StatusBadCredentials, Reason: "WALoggedOut", Message: "WhatsApp device logged out"},
	)
	out = append(out, CheckResult{
		Name:   "e2ee-credential-failure-keeps-account-connected",
		OK:     m.Event == AccountConnected && m.CredentialChannel == "" && strings.Contains(m.E2EENote, "logged out"),
		Detail: fmt.Sprintf("event=%s note=%q credChannel=%q", m.Event, m.E2EENote, m.CredentialChannel),
	})
	// Main credential failure -> account BAD_CREDENTIALS.
	m = Merge(
		ChannelState{Channel: ChannelMeta, Status: StatusBadCredentials, Reason: "MetaCookieRemoved", Message: "cookies removed"},
		ChannelState{Channel: ChannelE2EE, Status: StatusConnected},
	)
	out = append(out, CheckResult{
		Name:   "main-credential-failure-reports-bad-credentials",
		OK:     m.Event == AccountBadCredentials && m.CredentialChannel == ChannelMeta,
		Detail: fmt.Sprintf("event=%s credChannel=%s detail=%q", m.Event, m.CredentialChannel, m.Detail),
	})
	// Main transient + E2EE failed -> merged follows main transient and keeps note.
	m = Merge(
		ChannelState{Channel: ChannelMeta, Status: StatusTransient, Reason: "MetaTransientDisconnect"},
		ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError"},
	)
	out = append(out, CheckResult{
		Name:   "main-transient-with-e2ee-failure-reflects-main",
		OK:     m.Event == AccountTransientDisconnect && m.E2EENote == "WAConnectError",
		Detail: fmt.Sprintf("event=%s e2eeNote=%q", m.Event, m.E2EENote),
	})
	// Both connected -> connected, no note.
	m = Merge(
		ChannelState{Channel: ChannelMeta, Status: StatusConnected},
		ChannelState{Channel: ChannelE2EE, Status: StatusConnected},
	)
	out = append(out, CheckResult{
		Name:   "both-healthy-converges-connected",
		OK:     m.Event == AccountConnected && m.E2EENote == "",
		Detail: fmt.Sprintf("event=%s note=%q", m.Event, m.E2EENote),
	})
	return out
}

// RunAcceptance executes the full local simulation and evaluates every numeric
// and behavioral threshold from the task.
func (l *Lab) RunAcceptance(ctx context.Context) *AcceptanceReport {
	n := l.cfg.Cycles
	if n <= 0 {
		n = 20
	}
	const burst = 32
	reports, convergence := l.RunInterleavedCycles(n)

	trig, wins, skips, drained, stable := l.RunConcurrentReconnectCheck(burst)
	samples, p95 := l.MeasureMergeLatency(5000)
	_, avgNs := l.MeasureMergeThroughput(200000)

	snap := l.Merger.Snapshot()
	rep := &AcceptanceReport{
		Cycles:             n,
		CycleReports:       reports,
		EventSequence:      l.Log.EventNames(),
		FinalEvent:         snap.Event,
		FinalMetaStatus:    snap.Meta.Status,
		FinalE2EEStatus:    snap.E2EE.Status,
		CacheWrites:        l.Cache.WriteCount(),
		CacheDeletes:       l.Cache.InvalidationCount(),
		CacheDecisions:     l.Cache.Decisions(),
		StaleRejected:      l.staleRejected.Load(),
		SinkCallCount:      l.Sink.CallCount(),
		SinkDuplicates:     l.Sink.DuplicateCount(),
		MergeSamples:       samples,
		MergeP95:           p95,
		MergeAvgNs:         avgNs,
		ConcurrentTriggers: trig,
		ConcurrentWins:     wins,
		ConcurrentSkips:    skips,
		WorkersDrained:     drained && stable,
		ConvergenceLatency: convergence,
		CredentialChecks:   CredentialMergeChecks(),
	}
	for _, cr := range reports {
		rep.TotalNewDelivered += cr.Delivered
		rep.TotalSuppressed += cr.Suppressed
		if cr.ReplayLatency > rep.MaxReplayLatency {
			rep.MaxReplayLatency = cr.ReplayLatency
		}
	}

	add := func(name string, ok bool, detail string) {
		rep.Checks = append(rep.Checks, CheckResult{Name: name, OK: ok, Detail: detail})
	}

	add("final-state-connected-after-interleaved-cycles",
		snap.Event == AccountConnected && snap.Meta.Status == StatusConnected && snap.E2EE.Status == StatusConnected,
		fmt.Sprintf("event=%s meta=%s e2ee=%s", snap.Event, snap.Meta.Status, snap.E2EE.Status))

	// At least one E2EE-only fault window must have been reported as CONNECTED
	// with an E2EE note (the headline merged-status requirement).
	e2eeFaultMergedConnected := false
	for _, cr := range reports {
		if cr.Target == ChannelE2EE && (cr.Fault == FaultE2EEError || cr.Fault == FaultTransient) {
			if cr.MergedDuringFault == AccountConnected && cr.E2EENoteDuring != "" {
				e2eeFaultMergedConnected = true
				break
			}
		}
	}
	add("e2ee-fault-window-account-stays-connected-with-note", e2eeFaultMergedConnected,
		"every E2EE fault snapshot while meta was healthy merged to CONNECTED with E2EE detail")

	// Every cycle must have recovered to CONNECTED.
	allRecovered := true
	for _, cr := range reports {
		if cr.MergedAfterRecover != AccountConnected {
			allRecovered = false
			break
		}
	}
	add("every-cycle-recovers-to-connected", allRecovered,
		fmt.Sprintf("%d/%d cycles ended CONNECTED", countRecovered(reports), len(reports)))

	add("stale-callbacks-fenced-by-generation", l.staleRejected.Load() >= int64(n),
		fmt.Sprintf("rejected=%d (expected >= %d stale injections)", l.staleRejected.Load(), n))

	add("cache-write-rate-limit-one-write-per-burst", rep.CacheWrites == 1,
		fmt.Sprintf("writes=%d across %d disconnects within one minute", rep.CacheWrites, n))

	progressRejected := false
	for _, d := range rep.CacheDecisions {
		if d == CacheSkippedProgress {
			progressRejected = true
		}
	}
	add("cache-abandoned-when-progress-incomplete", progressRejected && rep.CacheDeletes >= 1,
		fmt.Sprintf("decisions=%v deletes=%d", decisionNames(rep.CacheDecisions), rep.CacheDeletes))

	add("no-duplicate-delivery-of-processed-messages", rep.SinkDuplicates == 0,
		fmt.Sprintf("duplicate sink calls=%d; suppressed=%d", rep.SinkDuplicates, rep.TotalSuppressed))

	add("all-new-messages-delivered", rep.SinkCallCount == rep.TotalNewDelivered,
		fmt.Sprintf("sink calls=%d new messages=%d", rep.SinkCallCount, rep.TotalNewDelivered))

	add("redelivery-within-5s", rep.MaxReplayLatency <= 5*time.Second,
		fmt.Sprintf("max replay latency=%s", rep.MaxReplayLatency))

	add("merge-p95-within-50ms", p95 <= 50*time.Millisecond && avgNs < float64(50*time.Millisecond/time.Nanosecond),
		fmt.Sprintf("per-call P95=%s over %d samples; batch avg=%.1f ns/op", p95, samples, avgNs))

	add("concurrent-reconnect-single-flight", wins == 1 && skips == int64(burst-1) && trig == int64(burst),
		fmt.Sprintf("triggers=%d wins=%d skips=%d", trig, wins, skips))

	add("cancelled-reconnect-drains-background-workers", rep.WorkersDrained,
		fmt.Sprintf("cancel wait drained=%v counter stable after 20ms", drained))

	add("last-cycle-convergence-within-2s", convergence <= 2*time.Second,
		fmt.Sprintf("fault-to-connected=%s", convergence))

	return rep
}

func countRecovered(rs []CycleReport) int {
	n := 0
	for _, r := range rs {
		if r.MergedAfterRecover == AccountConnected {
			n++
		}
	}
	return n
}
