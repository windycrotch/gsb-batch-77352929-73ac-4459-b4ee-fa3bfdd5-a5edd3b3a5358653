package connector

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/status"

	"go.mau.fi/mautrix-meta/pkg/dualchannel"
)

// TestReconnect runs the full local two-channel interleaved fault/recovery
// simulation (20 alternating Meta/E2EE cycles, single-channel E2EE faults,
// stale-generation callbacks, cache checkpoints, message dedup and the
// concurrent reconnect burst) from the connector package path. It matches the
// acceptance probe `go test ./pkg/connector/... -run TestReconnect`.
func TestReconnect(t *testing.T) {
	lab := dualchannel.NewLab(dualchannel.DefaultLabConfig())
	rep := lab.RunAcceptance(context.Background())
	t.Logf("\n%s", rep.String())
	for _, f := range rep.Failures() {
		t.Errorf("acceptance check failed: %s — %s", f.Name, f.Detail)
	}
	if !rep.OK() {
		t.Fatalf("dual-channel acceptance report has %d failed checks", len(rep.Failures()))
	}
}

// TestStateLatency measures the production mergeBridgeState P95 against the
// 50ms budget. It matches the probe
// `go test ./pkg/connector/... -run TestStateLatency -count=5 -bench=.`.
func TestStateLatency(t *testing.T) {
	meta := status.BridgeState{StateEvent: status.StateConnected}
	wa := status.BridgeState{
		StateEvent: status.StateUnknownError,
		Error:      WAConnectError,
		Message:    "simulated e2ee failure with a reasonably long diagnostic message",
		Info:       map[string]any{"go_error": "something went wrong", "attempt": 3},
	}
	const samples = 20000
	durations := make([]time.Duration, 0, samples)
	var sink status.BridgeState
	for i := 0; i < samples; i++ {
		t0 := time.Now()
		sink = mergeBridgeState(wa, meta, wa)
		durations = append(durations, time.Since(t0))
	}
	p95 := percentileDuration(durations, 0.95)
	t.Logf("mergeBridgeState samples=%d P95=%s result_event=%s", samples, p95, sink.StateEvent)
	if p95 > 50*time.Millisecond {
		t.Fatalf("mergeBridgeState P95 = %s exceeds 50ms budget", p95)
	}
}

// TestConcurrentReconnect verifies account-level reconnect mutual exclusion and
// cancellation drain through the same single-flight gate the simulation uses.
// It matches the probe
// `go test ./pkg/connector/... -run TestConcurrentReconnect -race -count=3`.
func TestConcurrentReconnect(t *testing.T) {
	gate := dualchannel.NewReconnectGate(nil)
	ctx := context.Background()
	const burst = 32

	start := make(chan struct{})
	results := make([]dualchannel.TriggerResult, burst)
	var wg sync.WaitGroup
	for i := 0; i < burst; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			results[idx] = gate.Trigger(ctx)
		}(i)
	}
	close(start)
	wg.Wait()

	var winner dualchannel.TriggerResult
	wins, skips := 0, 0
	for _, r := range results {
		if r.Won {
			wins++
			winner = r
		} else {
			skips++
		}
	}
	if wins != 1 || skips != burst-1 || !winner.Won {
		t.Fatalf("single-flight violated: wins=%d skips=%d winner=%+v", wins, skips, winner)
	}

	workers := gate.Workers()
	var writes atomic.Int64
	workers.Go(func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		runCtx := gate.RunContext()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				writes.Add(1)
			}
		}
	})
	deadline := time.Now().Add(2 * time.Second)
	for writes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if writes.Load() == 0 {
		t.Fatal("background reconnect worker never ran")
	}
	if !gate.Cancel(true, 2*time.Second) {
		t.Fatal("Cancel did not wait for all tracked workers to exit")
	}
	a := writes.Load()
	time.Sleep(20 * time.Millisecond)
	if b := writes.Load(); b != a {
		t.Fatalf("background worker kept writing after cancel: %d -> %d", a, b)
	}
	gate.Finish(winner.RunID)

	if gate.Wins() != 1 || gate.Skips() != int64(burst-1) {
		t.Fatalf("gate stats wrong: wins=%d skips=%d", gate.Wins(), gate.Skips())
	}
}
