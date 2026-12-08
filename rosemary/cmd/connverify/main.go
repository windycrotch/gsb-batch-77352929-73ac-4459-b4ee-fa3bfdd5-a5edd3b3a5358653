package main

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blue0x1/rosemary/rosemary/connectlimit"
)

type record struct {
	name   string
	ok     bool
	detail string
}

var (
	records  []record
	recordMu sync.Mutex
	failures int
	runStart = time.Now()
)

func check(name string, ok bool, format string, args ...interface{}) {
	detail := fmt.Sprintf(format, args...)
	recordMu.Lock()
	records = append(records, record{name: name, ok: ok, detail: detail})
	recordMu.Unlock()
	if ok {
		fmt.Printf("  \033[32m[PASS]\033[0m %-58s %s\n", name, detail)
	} else {
		failures++
		fmt.Printf("  \033[31m[FAIL]\033[0m %-58s %s\n", name, detail)
	}
}

func main() {
	// Hard safety net so a regression can never hang the verification run.
	watchdog := time.AfterFunc(120*time.Second, func() {
		fmt.Println("\nWATCHDOG: connverify exceeded 120s — aborting")
		os.Exit(2)
	})
	defer watchdog.Stop()

	fmt.Println("==============================================================")
	fmt.Println(" Rosemary connect-limit verification (real sockets, real limiter)")
	fmt.Printf(" time=%s  go=%s  os=%s\n", time.Now().Format("2006-01-02 15:04:05"), runtime.Version(), runtime.GOOS)
	fmt.Println(" caps: per-agent->target=4  per-agent=8  queue wait=3s  converge<2s")
	fmt.Println("==============================================================")

	scenarioManagerCaps()
	scenarioRealThreeSecondBudget()
	scenarioStressNoLeak()
	scenarioPerfP95()
	scenarioWireCapTimeout()
	scenarioLifecycle("agent")
	scenarioLifecycle("forward")
	scenarioLifecycle("shutdown")

	fmt.Println("\n==============================================================")
	fmt.Printf(" SUMMARY: %d checks, %d failures, elapsed %s, goroutines=%d\n",
		len(records), failures, time.Since(runStart).Truncate(time.Millisecond), runtime.NumGoroutine())
	fmt.Println("==============================================================")
	if failures > 0 {
		fmt.Println(" RESULT: FAILED")
		os.Exit(1)
	}
	fmt.Println(" RESULT: ALL CHECKS PASSED")
}

// ---------------------------------------------------------------------------
// Scenario 1: manager-level two-level caps and recognizable timeout
// ---------------------------------------------------------------------------

func scenarioManagerCaps() {
	fmt.Println("\n[1] Two-level caps + recognizable timeout (fast config)")
	m := connectlimit.New(connectlimit.Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 150 * time.Millisecond})
	defer m.Shutdown()
	ctx := context.Background()

	var held []*connectlimit.Lease
	for i := 0; i < 4; i++ {
		l, err := m.Acquire(ctx, "agent-1", "10.0.0.1", 80)
		if err != nil {
			check("hold 4 target leases", false, "err=%v", err)
			return
		}
		held = append(held, l)
	}

	t0 := time.Now()
	_, err := m.Acquire(ctx, "agent-1", "10.0.0.1", 80)
	wait := time.Since(t0)
	check("target cap 4: 5th request times out with code",
		strings.HasPrefix(err.Error(), "connect throttled") &&
			connectlimit.ErrorCode(err) == connectlimit.CodeQueueTimeout &&
			wait >= 120*time.Millisecond && wait < time.Second,
		"code=%s wait=%s err=%v", connectlimit.ErrorCode(err), wait.Truncate(time.Millisecond), err)

	// Four leases on a second target fill the agent-level cap (8 total).
	for i := 0; i < 4; i++ {
		l, err := m.Acquire(ctx, "agent-1", "10.0.0.2", 80)
		if err != nil {
			check("hold 4 second-target leases", false, "err=%v", err)
			return
		}
		held = append(held, l)
	}
	_, err = m.Acquire(ctx, "agent-1", "10.0.0.3", 80)
	check("agent cap 8: 9th request (fresh target) times out",
		connectlimit.ErrorCode(err) == connectlimit.CodeQueueTimeout,
		"code=%s err=%v", connectlimit.ErrorCode(err), err)

	// Double release must be harmless and accounting must return to zero.
	held[0].Release()
	held[0].Release()
	for _, l := range held[1:] {
		l.Release()
	}
	snap := m.Snapshot()
	check("idempotent release -> zero active/waiting",
		snap.TotalActive == 0 && snap.TotalWaiting == 0 && len(snap.Agents) == 0,
		"snapshot=%+v", snap)
}

// ---------------------------------------------------------------------------
// Scenario 2: the production 3-second queue budget, measured for real
// ---------------------------------------------------------------------------

func scenarioRealThreeSecondBudget() {
	fmt.Println("\n[2] Production queue budget is 3 seconds (measured)")
	m := connectlimit.New(connectlimit.DefaultConfig())
	defer m.Shutdown()
	ctx := context.Background()

	var held []*connectlimit.Lease
	for i := 0; i < connectlimit.DefaultTargetLimit; i++ {
		l, err := m.Acquire(ctx, "agent-1", "slow.blackhole", 80)
		if err != nil {
			check("fill target cap", false, "err=%v", err)
			return
		}
		held = append(held, l)
	}

	t0 := time.Now()
	_, err := m.Acquire(ctx, "agent-1", "slow.blackhole", 80)
	wait := time.Since(t0)
	check("overflow waits max 3s then returns connect_queue_timeout",
		connectlimit.ErrorCode(err) == connectlimit.CodeQueueTimeout &&
			wait >= 2800*time.Millisecond && wait <= 4500*time.Millisecond,
		"measured wait=%s (budget=3s) code=%s", wait.Round(time.Millisecond), connectlimit.ErrorCode(err))

	for _, l := range held {
		l.Release()
	}
}

// ---------------------------------------------------------------------------
// Scenario 3: high-volume mixed stress — no double count / release leak
// ---------------------------------------------------------------------------

func scenarioStressNoLeak() {
	fmt.Println("\n[3] Stress: 24 workers x 100 acquire/release cycles")
	m := connectlimit.New(connectlimit.Config{TargetLimit: 4, AgentLimit: 8, WaitTimeout: 200 * time.Millisecond})
	defer m.Shutdown()

	var wg sync.WaitGroup
	var admitted atomic.Int64
	var timeouts atomic.Int64
	for g := 0; g < 24; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			agentID := fmt.Sprintf("agent-%d", g%4)
			for i := 0; i < 100; i++ {
				host := fmt.Sprintf("target-%d", i%6)
				port := 80 + i%4
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				l, err := m.Acquire(ctx, agentID, host, port)
				cancel()
				if err != nil {
					if connectlimit.ErrorCode(err) == connectlimit.CodeQueueTimeout {
						timeouts.Add(1)
					}
					continue
				}
				admitted.Add(1)
				if d := time.Duration((i*13)%7) * time.Millisecond; d > 0 {
					time.Sleep(d)
				}
				l.Release()
			}
		}(g)
	}
	wg.Wait()
	snap := m.Snapshot()
	check("stress ends with zero active/waiting leases (no quota leak)",
		snap.TotalActive == 0 && snap.TotalWaiting == 0,
		"admitted=%d timeouts=%d snapshot=%+v", admitted.Load(), timeouts.Load(), snap)
}

// ---------------------------------------------------------------------------
// Scenario 4: normal path P95 first-byte latency + soak
// ---------------------------------------------------------------------------

func percentileDurations(in []time.Duration, p float64) time.Duration {
	if len(in) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), in...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

func scenarioPerfP95() {
	fmt.Println("\n[4] Normal path latency: loopback target, single target, concurrency 8")
	target, err := startTargetService()
	if err != nil {
		check("start target", false, "err=%v", err)
		return
	}
	defer target.close()
	host, port := target.hostPort()

	rec := &latencyRecorder{}
	m := connectlimit.New(connectlimit.DefaultConfig())
	defer m.Shutdown()
	proxy, err := startProxy(m, "agent-perf", host, port, nil, rec)
	if err != nil {
		check("start proxy", false, "err=%v", err)
		return
	}
	defer proxy.close()
	addr := proxy.listenAddr()

	runBatch := func(workers, total int) (int64, []time.Duration, []string) {
		seqCh := make(chan int, total)
		for i := 0; i < total; i++ {
			seqCh <- i
		}
		close(seqCh)
		var wg sync.WaitGroup
		var mu sync.Mutex
		var lats []time.Duration
		var errSamples []string
		var errs atomic.Int64
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for seq := range seqCh {
					r := pingClient(addr, seq, 10*time.Second)
					if r.dialErr != nil || r.readErr != nil || !strings.HasPrefix(r.line, "PONG ") {
						errs.Add(1)
						mu.Lock()
						if len(errSamples) < 8 {
							errSamples = append(errSamples, fmt.Sprintf("seq=%d dialErr=%v readErr=%v line=%q", seq, r.dialErr, r.readErr, r.line))
						}
						mu.Unlock()
						continue
					}
					mu.Lock()
					lats = append(lats, r.latency)
					mu.Unlock()
				}
			}()
		}
		wg.Wait()
		return errs.Load(), lats, errSamples
	}

	const total = 200
	start := time.Now()
	errs, lats, errSamples := runBatch(8, total) // exactly the required concurrency-8 shape
	wall := time.Since(start)
	p50 := percentileDurations(lats, 0.50)
	p95 := percentileDurations(lats, 0.95)
	p99 := percentileDurations(lats, 0.99)
	maxLat := percentileDurations(lats, 1.0)
	fb := rec.snapshot()
	fbP95 := percentileDurations(fb, 0.95)

	check("200 requests at concurrency 8 all return PONG",
		errs == 0 && len(lats) == total, "ok=%d errors=%d wall=%s samples=%v", len(lats), errs, wall.Round(time.Millisecond), errSamples)
	check("CLIENT-observed first-byte P95 <= 300ms",
		p95 <= 300*time.Millisecond, "p50=%s p95=%s p99=%s max=%s",
		p50.Round(time.Microsecond), p95.Round(time.Microsecond), p99.Round(time.Microsecond), maxLat.Round(time.Microsecond))
	check("Proxy handler first-byte P95 <= 300ms",
		fbP95 <= 300*time.Millisecond, "handler p50=%s p95=%s n=%d",
		percentileDurations(fb, 0.5).Round(time.Microsecond), fbP95.Round(time.Microsecond), len(fb))

	// Heavier soak to exercise queueing under contention.
	rec2 := &latencyRecorder{}
	proxy.firstByte = rec2
	errs2, lats2, errSamples2 := runBatch(32, 1000)
	snap := m.Snapshot()
	check("soak 1000 requests @concurrency32: zero failures and zero quota leak",
		errs2 == 0 && len(lats2) == 1000 && snap.TotalActive == 0 && snap.TotalWaiting == 0,
		"ok=%d errors=%d p95=%s snap=%+v samples=%v", len(lats2), errs2,
		percentileDurations(lats2, 0.95).Round(time.Microsecond), snap, errSamples2)
}

// ---------------------------------------------------------------------------
// Scenario 5: cap + 3s recognizable failure through REAL proxy sockets
// ---------------------------------------------------------------------------

func scenarioWireCapTimeout() {
	fmt.Println("\n[5] End-to-end cap on the wire: 12 clients, gated agent dials")
	target, err := startTargetService()
	if err != nil {
		check("start target", false, "err=%v", err)
		return
	}
	defer target.close()
	host, port := target.hostPort()
	key := connectlimit.TargetKey("agent-wire", host, port)

	gate := newDialGate()
	m := connectlimit.New(connectlimit.DefaultConfig())
	defer m.Shutdown()
	proxy, err := startProxy(m, "agent-wire", host, port, gate.dial, &latencyRecorder{})
	if err != nil {
		check("start proxy", false, "err=%v", err)
		return
	}
	defer proxy.close()
	addr := proxy.listenAddr()

	const n = 12
	results := make(chan clientReply, n)
	for i := 0; i < n; i++ {
		go func(seq int) { results <- pingClient(addr, 500+seq, 15*time.Second) }(i)
	}

	// Wait until exactly the 4 target slots are occupied by gated dials AND
	// all 8 overflow requests have enqueued (synchronize on the limiter's
	// own state, not on a single gauge, so a busy machine cannot race us).
	ready5 := waitFor(10*time.Second, 5*time.Millisecond, func() bool {
		return gate.inFlight.Load() == 4 && m.Snapshot().TotalWaiting == 8
	})
	snap := m.Snapshot()
	targetSnap := snap.Agents["agent-wire"].Targets[key]
	check("only 4 establishments admitted to one target (cap=4)",
		ready5 && gate.maxInFlight.Load() <= 4 && targetSnap.Active == 4,
		"ready=%v inFlight=%d maxInFlight=%d targetActive=%d waiting=%d",
		ready5, gate.inFlight.Load(), gate.maxInFlight.Load(), targetSnap.Active, snap.TotalWaiting)
	check("remaining 8 requests are queued in the limiter",
		snap.TotalWaiting == 8, "totalWaiting=%d snap=%+v", snap.TotalWaiting, snap)
	if !ready5 {
		gate.release()
		return
	}

	// Collect the 8 timeout failures (the 4 gated clients cannot finish yet).
	var timeoutReplies []clientReply
	deadline := time.Now().Add(9 * time.Second)
	for len(timeoutReplies) < 8 && time.Now().Before(deadline) {
		select {
		case r := <-results:
			if strings.HasPrefix(r.line, "ERR "+connectlimit.CodeQueueTimeout) {
				timeoutReplies = append(timeoutReplies, r)
			} else {
				// Unexpected early completion; fail fast with full diagnostics.
				check("overflow client got timeout frame", false,
					"unexpected reply: line=%q dialErr=%v readErr=%v", r.line, r.dialErr, r.readErr)
				gate.release()
				return
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	check("8 queued clients receive recognizable ERR connect_queue_timeout",
		len(timeoutReplies) == 8, "received=%d", len(timeoutReplies))

	var minWait, maxWait time.Duration
	for i, r := range timeoutReplies {
		if i == 0 || r.latency < minWait {
			minWait = r.latency
		}
		if r.latency > maxWait {
			maxWait = r.latency
		}
	}
	check("timeout failures bounded by the 3s budget (not infinite hang)",
		len(timeoutReplies) == 8 && minWait >= 2700*time.Millisecond && maxWait <= 5*time.Second,
		"client-measured wait min=%s max=%s", minWait.Round(time.Millisecond), maxWait.Round(time.Millisecond))

	// Release the gated dials: the 4 admitted clients now complete.
	gate.release()
	var pongOK int
	remainDeadline := time.Now().Add(8 * time.Second)
	for pongOK < 4 && time.Now().Before(remainDeadline) {
		select {
		case r := <-results:
			if strings.HasPrefix(r.line, "PONG ") {
				pongOK++
			} else {
				check("gated client eventually PONG", false, "reply=%q", r.line)
			}
		case <-time.After(100 * time.Millisecond):
		}
	}
	check("4 admitted clients succeed after gate release", pongOK == 4, "pong=%d/4", pongOK)

	// Every handler and socket must drain.
	drained := waitFor(3*time.Second, 10*time.Millisecond, func() bool {
		return proxy.activeHandlers.Load() == 0 && proxy.openClients.Load() == 0 &&
			target.openConns.Load() == 0 && gate.inFlight.Load() == 0
	})
	snap = m.Snapshot()
	check("all handlers/client/target sockets closed and quota returned",
		drained && snap.TotalActive == 0 && snap.TotalWaiting == 0,
		"handlers=%d openClients=%d targetConns=%d gateInFlight=%d snap=%+v",
		proxy.activeHandlers.Load(), proxy.openClients.Load(), target.openConns.Load(),
		gate.inFlight.Load(), snap)
}

// ---------------------------------------------------------------------------
// Scenarios 6-8: convergence on agent disconnect / forward delete / shutdown
// ---------------------------------------------------------------------------

func scenarioLifecycle(kind string) {
	titles := map[string]string{
		"agent":    "[6] Agent mid-disconnect: slots/waits cleared <2s, reconnect works",
		"forward":  "[7] Forward deleted: target scope cleared <2s, same target re-admits",
		"shutdown": "[8] Service shutdown: all waits/leases/aborts converge <2s, restart works",
	}
	fmt.Println("\n" + titles[kind])

	target, err := startTargetService()
	if err != nil {
		check(kind+" start target", false, "err=%v", err)
		return
	}
	defer target.close()
	host, port := target.hostPort()

	gate := newDialGate()
	m := connectlimit.New(connectlimit.DefaultConfig())
	proxy, err := startProxy(m, "agent-lc", host, port, gate.dial, &latencyRecorder{})
	if err != nil {
		check(kind+" start proxy", false, "err=%v", err)
		return
	}
	addr := proxy.listenAddr()
	defer proxy.close()

	const activeN, queuedN = 4, 6
	allN := activeN + queuedN
	results := make(chan clientReply, allN)
	for i := 0; i < allN; i++ {
		go func(seq int) { results <- pingClient(addr, 900+seq, 12*time.Second) }(i)
	}

	ready := waitFor(10*time.Second, 5*time.Millisecond, func() bool {
		return gate.inFlight.Load() == activeN && m.Snapshot().TotalWaiting == queuedN
	})
	check(kind+" setup: 4 gated establishments + 6 queued", ready,
		"inFlight=%d waiting=%d", gate.inFlight.Load(), m.Snapshot().TotalWaiting)
	if !ready {
		gate.release()
		return
	}

	wantCode := map[string]string{
		"agent":    connectlimit.CodeAgentGone,
		"forward":  connectlimit.CodeTargetRemoved,
		"shutdown": connectlimit.CodeClosed,
	}[kind]

	eventAt := time.Now()
	switch kind {
	case "agent":
		m.ResetAgent("agent-lc") // same hook cleanupAgentConn calls: releaseConnectSlotsForAgent
	case "forward":
		m.CancelTarget("agent-lc", host, port) // new hook wired into forward deletion
	case "shutdown":
		m.Shutdown() // new hook wired into cleanupAll / signal handler
	}

	// Collect every client outcome and measure convergence from the event.
	type outcome struct {
		r  clientReply
		at time.Time
	}
	var outs []outcome
	collectDeadline := time.Now().Add(3 * time.Second)
	for len(outs) < allN && time.Now().Before(collectDeadline) {
		remaining := time.Until(collectDeadline)
		if remaining <= 0 {
			break
		}
		select {
		case r := <-results:
			outs = append(outs, outcome{r: r, at: time.Now()})
		case <-time.After(remaining):
		}
	}

	var exactCode, aborted, endedOther int
	var maxConv time.Duration
	for _, o := range outs {
		conv := o.at.Sub(eventAt)
		if conv > maxConv {
			maxConv = conv
		}
		switch {
		case strings.HasPrefix(o.r.line, "ERR "+wantCode):
			exactCode++
		case strings.HasPrefix(o.r.line, "ERR connect_aborted"):
			aborted++
		default:
			endedOther++
		}
	}
	check(kind+" all 10 clients ended within 2s of event",
		len(outs) == allN && maxConv <= connectlimit.ConvergenceBudget,
		"collected=%d/%d maxConvergence=%s budget=%s", len(outs), allN,
		maxConv.Round(time.Millisecond), connectlimit.ConvergenceBudget)
	check(kind+" 6 queued requests got the exact recognizable teardown code",
		exactCode == queuedN, "code=%s matched=%d/%d (aborted-active=%d other=%d)",
		wantCode, exactCode, queuedN, aborted, endedOther)
	check(kind+" 4 in-flight dial handlers were aborted and closed",
		aborted == activeN && endedOther == 0, "aborted=%d active=%d other=%d", aborted, activeN, endedOther)

	socketsDrained := waitFor(2*time.Second, 5*time.Millisecond, func() bool {
		return proxy.activeHandlers.Load() == 0 && proxy.openClients.Load() == 0 &&
			target.openConns.Load() == 0 && gate.inFlight.Load() == 0
	})
	snap := m.Snapshot()
	check(kind+" handlers, client sockets and target sockets all closed",
		socketsDrained,
		"handlers=%d openClients=%d targetConns=%d gateInFlight=%d",
		proxy.activeHandlers.Load(), proxy.openClients.Load(), target.openConns.Load(), gate.inFlight.Load())
	check(kind+" limiter accounting empty after convergence",
		snap.TotalActive == 0 && snap.TotalWaiting == 0 && (kind == "shutdown" || len(snap.Agents) == 0),
		"snapshot=%+v", snap)

	if kind == "shutdown" {
		proxy.close()
		// Service restart: a fresh manager/proxy/target serves new requests.
		target2, _ := startTargetService()
		defer target2.close()
		h2, p2 := target2.hostPort()
		m2 := connectlimit.New(connectlimit.DefaultConfig())
		defer m2.Shutdown()
		proxy2, err := startProxy(m2, "agent-restart", h2, p2, nil, &latencyRecorder{})
		if err != nil {
			check("shutdown restart proxy", false, "err=%v", err)
			return
		}
		defer proxy2.close()
		var ok int64
		var wg sync.WaitGroup
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(seq int) {
				defer wg.Done()
				r := pingClient(proxy2.listenAddr(), seq, 10*time.Second)
				if strings.HasPrefix(r.line, "PONG ") {
					atomic.AddInt64(&ok, 1)
				}
			}(i)
		}
		wg.Wait()
		check("after shutdown+restart, 8 concurrent requests succeed immediately",
			ok == 8, "pong=%d/8", ok)
		return
	}

	// Agent reconnect (same ID) or forward re-creation (same key): release
	// the gate and prove new requests are admitted immediately on clean quota.
	gate.release()
	var ok int64
	var latMu sync.Mutex
	var lats []time.Duration
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(seq int) {
			defer wg.Done()
			r := pingClient(addr, 2000+seq, 10*time.Second)
			if strings.HasPrefix(r.line, "PONG ") {
				atomic.AddInt64(&ok, 1)
				latMu.Lock()
				lats = append(lats, r.latency)
				latMu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	p95 := percentileDurations(lats, 0.95)
	snap = m.Snapshot()
	check(kind+" recovery: 8 concurrent new requests succeed immediately",
		ok == 8 && p95 < 300*time.Millisecond && snap.TotalActive == 0,
		"pong=%d/8 p95=%s snapshotActive=%d", ok, p95.Round(time.Microsecond), snap.TotalActive)
}
