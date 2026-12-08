package dualchannel

import (
	"context"
	"testing"
	"time"
)

// TestDualChannelAcceptance runs the complete local two-channel simulation
// described in the task and asserts every threshold: state event sequence,
// cache write count, message dedup, 5s redelivery, single-flight reconnect,
// cancellation drain and the 50ms merge P95 budget.
func TestDualChannelAcceptance(t *testing.T) {
	lab := NewLab(DefaultLabConfig())
	rep := lab.RunAcceptance(context.Background())
	t.Logf("\n%s", rep.String())
	for _, f := range rep.Failures() {
		t.Errorf("acceptance check failed: %s — %s", f.Name, f.Detail)
	}
	if !rep.OK() {
		t.Fatalf("acceptance report has %d failed checks", len(rep.Failures()))
	}
}

// TestReconnect is the repeated interleaved disconnect / single-channel fault /
// recovery scenario. It matches the generated toolchain probe
// `go test ./pkg/dualchannel/... -run TestReconnect -count=1`.
func TestReconnect(t *testing.T) {
	for round := 0; round < 3; round++ {
		lab := NewLab(LabConfig{
			Clock:          RealClock{},
			CacheInterval:  time.Minute,
			ConnectLatency: time.Millisecond,
			Cycles:         20,
			Conversations:  3,
		})
		reports, convergence := lab.RunInterleavedCycles(20)

		if len(reports) != 20 {
			t.Fatalf("round %d: got %d cycle reports, want 20", round, len(reports))
		}
		snap := lab.Merger.Snapshot()
		if snap.Event != AccountConnected || snap.Meta.Status != StatusConnected || snap.E2EE.Status != StatusConnected {
			t.Fatalf("round %d final state not fully connected: %+v", round, snap)
		}
		for _, cr := range reports {
			if cr.MergedAfterRecover != AccountConnected {
				t.Fatalf("round %d cycle %d target=%s did not recover: event=%s",
					round, cr.Index, cr.Target, cr.MergedAfterRecover)
			}
		}
		if convergence > 2*time.Second {
			t.Fatalf("round %d last-cycle convergence %s > 2s", round, convergence)
		}
		if got := lab.Cache.WriteCount(); got != 1 {
			t.Fatalf("round %d cache writes = %d, want exactly 1 in the burst", round, got)
		}
		if got := lab.Sink.DuplicateCount(); got != 0 {
			t.Fatalf("round %d duplicate sink deliveries = %d, want 0", round, got)
		}
		if lab.Sink.CallCount() != 60 {
			t.Fatalf("round %d sink calls = %d, want 60 (20 cycles * 3 new)", round, lab.Sink.CallCount())
		}
		if lab.staleRejected.Load() < 20 {
			t.Fatalf("round %d stale callbacks rejected = %d, want >= 20", round, lab.staleRejected.Load())
		}
		t.Logf("round %d OK: convergence=%s cacheWrites=%d staleRejected=%d maxReplay=%s events=%d",
			round, convergence, lab.Cache.WriteCount(), lab.staleRejected.Load(), maxReplay(reports), len(lab.Log.EventNames()))
	}
}

// TestReconnectSingleChannelFault specifically verifies the headline merge
// rule over many E2EE-only faults: the account never leaves CONNECTED and the
// E2EE error is attached every time.
func TestReconnectSingleChannelFault(t *testing.T) {
	lab := NewLab(DefaultLabConfig())
	lab.connectChannel(lab.Meta)
	lab.connectChannel(lab.E2EE)

	for i := 0; i < 50; i++ {
		gen := lab.E2EE.Generation()
		lab.emit(ChannelE2EE, gen, StatusFailed, "WAConnectError", "e2ee fault #"+itoa(i))
		snap := lab.Merger.Snapshot()
		if snap.Event != AccountConnected {
			t.Fatalf("iter %d: account event = %s while only E2EE faulted, want CONNECTED", i, snap.Event)
		}
		if snap.E2EENote == "" {
			t.Fatalf("iter %d: missing E2EE error note", i)
		}
		// Recover E2EE with a new epoch.
		newGen := lab.E2EE.NextGeneration()
		lab.emit(ChannelE2EE, newGen, StatusConnected, "", "")
		snap = lab.Merger.Snapshot()
		if snap.Event != AccountConnected || snap.E2EENote != "" {
			t.Fatalf("iter %d: after E2EE recovery snapshot=%+v", i, snap)
		}
	}

	// Symmetric: Meta fault dominates the merged event even if E2EE is down.
	for i := 0; i < 20; i++ {
		eg := lab.E2EE.Generation()
		lab.emit(ChannelE2EE, eg, StatusFailed, "WAConnectError", "wa down")
		mg := lab.Meta.Generation()
		lab.emit(ChannelMeta, mg, StatusTransient, "MetaTransientDisconnect", "meta jitter")
		snap := lab.Merger.Snapshot()
		if snap.Event != AccountTransientDisconnect {
			t.Fatalf("meta fault iter %d: event = %s, want TRANSIENT_DISCONNECT", i, snap.Event)
		}
		// Recover both.
		lab.emit(ChannelMeta, lab.Meta.NextGeneration(), StatusConnected, "", "")
		lab.emit(ChannelE2EE, lab.E2EE.NextGeneration(), StatusConnected, "", "")
	}
	snap := lab.Merger.Snapshot()
	if snap.Event != AccountConnected {
		t.Fatalf("final event = %s, want CONNECTED", snap.Event)
	}
}

// TestStateLatency measures single merge latency and asserts P95 <= 50ms.
// Matches the probe `go test ./pkg/dualchannel/... -run TestStateLatency -count=5`.
func TestStateLatency(t *testing.T) {
	lab := NewLab(DefaultLabConfig())
	samples, p95 := lab.MeasureMergeLatency(20000)
	_, avgNs := lab.MeasureMergeThroughput(500000)
	t.Logf("merge samples=%d P95=%s (budget 50ms); batch avg=%.1f ns/op", samples, p95, avgNs)
	if p95 > 50*time.Millisecond {
		t.Fatalf("merge P95 = %s exceeds 50ms budget", p95)
	}
	if avgNs >= float64(50*time.Millisecond/time.Nanosecond) {
		t.Fatalf("merge avg = %.1f ns/op exceeds 50ms budget", avgNs)
	}

	// Also measure through the Merger.Update path (lock + listener-free) since
	// that is the production-facing entry.
	const n = 10000
	durations := make([]time.Duration, 0, n)
	m := NewMerger()
	e2ee := ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError", Generation: 1}
	for i := 0; i < n; i++ {
		e2ee.Generation = uint64(i + 1)
		t0 := time.Now()
		m.Update(e2ee)
		durations = append(durations, time.Since(t0))
	}
	p95Update := P95(durations)
	t.Logf("merger.Update samples=%d P95=%s (budget 50ms)", n, p95Update)
	if p95Update > 50*time.Millisecond {
		t.Fatalf("Merger.Update P95 = %s exceeds 50ms budget", p95Update)
	}
}

// BenchmarkMergeState benchmarks the pure merge used on every state event.
func BenchmarkMergeState(b *testing.B) {
	meta := ChannelState{Channel: ChannelMeta, Status: StatusConnected}
	e2ee := ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError", Message: "down"}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = Merge(meta, e2ee)
	}
}

// BenchmarkMergerUpdate benchmarks the fenced update path.
func BenchmarkMergerUpdate(b *testing.B) {
	m := NewMerger()
	st := ChannelState{Channel: ChannelE2EE, Status: StatusConnected}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		st.Generation = uint64(i + 1)
		m.Update(st)
	}
}

// TestConcurrentReconnect matches the probe
// `go test ./pkg/dualchannel/... -run TestConcurrentReconnect -race -count=3`.
func TestConcurrentReconnect(t *testing.T) {
	lab := NewLab(DefaultLabConfig())
	trig, wins, skips, drained, stable := lab.RunConcurrentReconnectCheck(64)
	t.Logf("burst: triggers=%d wins=%d skips=%d drained=%v stable=%v", trig, wins, skips, drained, stable)
	if trig != 64 || wins != 1 || skips != 63 {
		t.Fatalf("single-flight violated: trig=%d wins=%d skips=%d", trig, wins, skips)
	}
	if !drained || !stable {
		t.Fatalf("cancelled reconnect left workers or continued writes: drained=%v stable=%v", drained, stable)
	}

	// Repeated bursts on the same gate: each burst after Finish yields exactly
	// one winner and no cross-round leakage.
	for round := 0; round < 10; round++ {
		trig, wins, skips, drained, stable := lab.RunConcurrentReconnectCheck(16)
		if trig != 16 || wins != 1 || skips != 15 || !drained || !stable {
			t.Fatalf("round %d bad result: trig=%d wins=%d skips=%d drained=%v stable=%v",
				round, trig, wins, skips, drained, stable)
		}
	}
}

// TestRedeliveryFiveSecondBudget drives a larger batch with artificial sink
// latency and asserts per-run completion stays well inside 5 seconds and that
// the recovery replay completes the conversation.
func TestRedeliveryFiveSecondBudget(t *testing.T) {
	lab := NewLab(LabConfig{
		Clock:          RealClock{},
		CacheInterval:  time.Minute,
		ConnectLatency: time.Millisecond,
		SinkDelay:      2 * time.Millisecond,
		Cycles:         1,
		Conversations:  1,
	})
	// 40 messages across one conversation; 2ms sink delay each => ~80ms.
	var batch []Message
	for i := 0; i < 40; i++ {
		batch = append(batch, Message{ConvID: "budget", ID: "b-" + itoa(i), Seq: int64(i + 1)})
	}
	start := time.Now()
	m := lab.Delivery.Replay(context.Background(), batch)
	elapsed := time.Since(start)
	if m.Delivered != 40 {
		t.Fatalf("delivered=%d want 40 (metrics %+v)", m.Delivered, m)
	}
	if elapsed > 5*time.Second {
		t.Fatalf("redelivery took %s > 5s", elapsed)
	}
	if m.Latency > 5*time.Second {
		t.Fatalf("reported latency %s > 5s", m.Latency)
	}
	t.Logf("40 messages redelivered in %s (budget 5s)", elapsed)
}

func maxReplay(rs []CycleReport) time.Duration {
	var max time.Duration
	for _, r := range rs {
		if r.ReplayLatency > max {
			max = r.ReplayLatency
		}
	}
	return max
}

// itoa is a tiny allocation-free-ish integer formatter for test labels.
func itoa(i int) string {
	if i == 0 {
		return "0"
	}
	neg := i < 0
	if neg {
		i = -i
	}
	var buf [20]byte
	pos := len(buf)
	for i > 0 {
		pos--
		buf[pos] = byte('0' + i%10)
		i /= 10
	}
	if neg {
		pos--
		buf[pos] = '-'
	}
	return string(buf[pos:])
}
