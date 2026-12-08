package acceptance_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/centrifugal/gocent/v4"
	"github.com/centrifugal/gocent/v4/acceptance"
)

// testData is the same small payload every acceptance broadcast carries.
var testData = []byte(`{"message":"hello-centrifugo"}`)

const mebi = 1 << 20

// newAcceptClient builds a real gocent client against the scripted mock and
// closes it when the test ends.
func newAcceptClient(tb testing.TB, m *acceptance.ScriptedMock, auto gocent.AutoBatch, tweak ...func(*gocent.Config)) *gocent.Client {
	tb.Helper()
	cfg := gocent.Config{
		APIEndpoint:    m.Addr(),
		APIKey:         "acceptance-key",
		RequestTimeout: 10 * time.Second,
		AutoBatch:      auto,
	}
	for _, fn := range tweak {
		fn(&cfg)
	}
	c, err := gocent.New(cfg)
	if err != nil {
		tb.Fatalf("gocent.New: %v", err)
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	return c
}

func withRequestTimeout(d time.Duration) func(*gocent.Config) {
	return func(cfg *gocent.Config) { cfg.RequestTimeout = d }
}

// fastRetryOpts retries after a fixed 1ms wait and allows several attempts;
// the convergence scenarios need determinism and speed, not backoff timing
// (the budget test exercises the default jittered wait).
func fastRetryOpts() gocent.BroadcastRetryOptions {
	return gocent.BroadcastRetryOptions{
		MaxAttempts: 3,
		OnAttemptErr: func(ctx context.Context, _ gocent.BroadcastAttempt) error {
			return gocent.Wait(ctx, time.Millisecond)
		},
	}
}

func broadcastReq(channels []string, key string) gocent.BroadcastRequest {
	return gocent.BroadcastRequest{Channels: channels, Data: testData, IdempotencyKey: key}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// memBytesDelta returns b-a as a signed delta of runtime memory counters.
// MemStats sizes are byte counts on every supported platform and stay far
// below MaxInt64, so the uint64->int64 conversion cannot overflow.
func memBytesDelta(a, b uint64) int64 {
	return int64(b) - int64(a) //nolint:gosec // G115: memory counters are << 2^63
}

// percentile returns the p-th percentile (p in (0,1]) of d using nearest
// rank, the same definition a load report uses for P95/P99.
func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(d)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(d) {
		idx = len(d) - 1
	}
	return d[idx]
}

// TestBroadcastRetryConvergence is the A1/A2/A7/A8/A10 core: a broadcast with
// successful, temporarily failing and permanently failing channels converges
// to exactly one terminal outcome per list item, and every ChannelResult.
// Attempts equals the number of times the mock handled that channel entry.
//
// The task's verification probe runs it with -count=20 to catch scheduling
// flakes and cross-call state leakage.
func TestBroadcastRetryConvergence(t *testing.T) {
	t.Run("mixed-script", func(t *testing.T) {
		modes := []struct {
			name string
			auto gocent.AutoBatch
		}{
			{name: "no-autobatch", auto: gocent.AutoBatch{}},
			{name: "autobatch-mi8-mb8", auto: gocent.AutoBatch{MaxInFlight: 8, MaxBatchSize: 8}},
			{name: "autobatch-mi1-mb2", auto: gocent.AutoBatch{MaxInFlight: 1, MaxBatchSize: 2}},
		}
		for _, mode := range modes {
			t.Run(mode.name, func(t *testing.T) {
				runMixedConvergence(t, mode.auto)
			})
		}
	})
	t.Run("repeated-names", runRepeatedChannelNames)
	t.Run("all-permanent-one-request", runAllPermanentNoSecondRequest)
	t.Run("concurrent-parity-autobatch", runConcurrentParity)
}

func runMixedConvergence(t *testing.T, auto gocent.AutoBatch) {
	t.Helper()
	m := acceptance.NewScriptedMock(t)
	chs := []string{"ok-1", "ok-2", "temp-1", "temp-2", "temp-3", "perm-1", "perm-2"}
	for _, ch := range []string{"temp-1", "temp-2", "temp-3"} {
		m.SetScript(ch, acceptance.Temp(), acceptance.OK())
	}
	m.SetScript("perm-1", acceptance.Perm(102, "unknown channel"))
	m.SetScript("perm-2", acceptance.Perm(102, "unknown channel"))
	c := newAcceptClient(t, m, auto)

	res, err := c.BroadcastWithRetry(t.Context(), broadcastReq(chs, "mixed-key"), fastRetryOpts())

	var be *gocent.BroadcastFailedChannelsError
	if !errors.As(err, &be) {
		t.Fatalf("BroadcastWithRetry err = %v, want *BroadcastFailedChannelsError", err)
	}
	if gocent.Retryable(err) {
		t.Errorf("Retryable(err) = true after only permanent failures remain")
	}
	if be.Total != len(chs) || len(be.Failed) != 2 {
		t.Fatalf("BE Total=%d Failed=%d, want Total=%d Failed=2", be.Total, len(be.Failed), len(chs))
	}
	if !res.Replied || res.Attempts != 2 || res.IdempotencyKey != "mixed-key" {
		t.Errorf("result meta: Replied=%v Attempts=%d Key=%q", res.Replied, res.Attempts, res.IdempotencyKey)
	}

	for i, ch := range chs {
		cr := res.Channels[i]
		if cr.Channel != ch {
			t.Errorf("entry %d: channel=%q want %q (positional merge broken)", i, cr.Channel, ch)
		}
		hits := m.ChannelHits(ch)
		switch {
		case strings.HasPrefix(ch, "ok-"):
			if cr.Err != nil || cr.Attempts != 1 || hits != 1 {
				t.Errorf("%s: Err=%v Attempts=%d serverHits=%d, want success/1/1", ch, cr.Err, cr.Attempts, hits)
			}
			if cr.Result.Offset != 1 {
				t.Errorf("%s: offset=%d want 1", ch, cr.Result.Offset)
			}
		case strings.HasPrefix(ch, "temp-"):
			if cr.Err != nil || cr.Attempts != 2 || hits != 2 {
				t.Errorf("%s: Err=%v Attempts=%d serverHits=%d, want converged success/2/2", ch, cr.Err, cr.Attempts, hits)
			}
			if cr.Result.Offset != 1 {
				t.Errorf("%s: converged offset=%d want 1 (the failed attempt must not publish)", ch, cr.Result.Offset)
			}
		case strings.HasPrefix(ch, "perm-"):
			if !errors.Is(cr.Err, gocent.ErrUnknownChannel) || cr.Attempts != 1 || hits != 1 {
				t.Errorf("%s: Err=%v Attempts=%d serverHits=%d, want ErrUnknownChannel/1/1", ch, cr.Err, cr.Attempts, hits)
			}
		}
	}

	logs := m.Broadcasts()
	if len(logs) != 2 {
		t.Fatalf("mock carried %d broadcast commands, want 2: %+v", len(logs), logs)
	}
	if !equalStrings(logs[0].Channels, chs) {
		t.Errorf("attempt 1 channels = %v, want %v", logs[0].Channels, chs)
	}
	wantRetry := []string{"temp-1", "temp-2", "temp-3"}
	if !equalStrings(logs[1].Channels, wantRetry) {
		t.Errorf("retry channels = %v, want only %v", logs[1].Channels, wantRetry)
	}
	for _, l := range logs {
		if l.Key != "mixed-key" {
			t.Errorf("broadcast with key %q, want mixed-key on every attempt", l.Key)
		}
	}
	// A2/anti-shortcut: settled channels (successful or permanent) are never
	// sent again under the same idempotency key.
	for _, ch := range logs[1].Channels {
		if strings.HasPrefix(ch, "ok-") || strings.HasPrefix(ch, "perm-") {
			t.Errorf("retry resent already-settled channel %q", ch)
		}
	}
}

// A7: duplicate channel names are separate list items and converge on their
// own positions; the mock scripts the two same-named entries of each attempt
// independently by occurrence.
func runRepeatedChannelNames(t *testing.T) {
	t.Helper()
	m := acceptance.NewScriptedMock(t)
	chs := []string{"dup-ok", "dup-ok", "dup-flaky", "dup-flaky", "dup-perm"}
	// Occurrences 0,1 (attempt 1's two entries) are temporary; occurrences
	// 2,3 (the retry's two entries) succeed.
	m.SetScript("dup-flaky", acceptance.Temp(), acceptance.Temp(), acceptance.OK(), acceptance.OK())
	m.SetScript("dup-perm", acceptance.Perm(102, "unknown channel"))
	c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 8, MaxBatchSize: 8})

	res, err := c.BroadcastWithRetry(t.Context(), broadcastReq(chs, "dup-key"), fastRetryOpts())
	var be *gocent.BroadcastFailedChannelsError
	if !errors.As(err, &be) || len(be.Failed) != 1 || be.Failed[0].Channel != "dup-perm" {
		t.Fatalf("err=%v, want BE with only dup-perm failed", err)
	}
	wantAttempts := []int{1, 1, 2, 2, 1}
	for i, cr := range res.Channels {
		if cr.Channel != chs[i] {
			t.Errorf("entry %d channel=%q want %q", i, cr.Channel, chs[i])
		}
		if cr.Attempts != wantAttempts[i] {
			t.Errorf("entry %d (%s): Attempts=%d want %d", i, chs[i], cr.Attempts, wantAttempts[i])
		}
	}
	if res.Channels[0].Err != nil || res.Channels[1].Err != nil {
		t.Errorf("dup-ok entries must succeed independently: %+v %+v", res.Channels[0], res.Channels[1])
	}
	if res.Channels[0].Result.Offset == res.Channels[1].Result.Offset {
		t.Errorf("the two duplicate entries got the same offset %d: replies were mixed up", res.Channels[0].Result.Offset)
	}
	if res.Channels[2].Err != nil || res.Channels[3].Err != nil {
		t.Errorf("dup-flaky entries must converge: %+v %+v", res.Channels[2], res.Channels[3])
	}
	if !errors.Is(res.Channels[4].Err, gocent.ErrUnknownChannel) {
		t.Errorf("dup-perm: %v want ErrUnknownChannel", res.Channels[4].Err)
	}
	logs := m.Broadcasts()
	if len(logs) != 2 {
		t.Fatalf("dispatches=%d want 2", len(logs))
	}
	if !equalStrings(logs[0].Channels, chs) {
		t.Errorf("attempt 1 = %v want %v", logs[0].Channels, chs)
	}
	if !equalStrings(logs[1].Channels, []string{"dup-flaky", "dup-flaky"}) {
		t.Errorf("retry = %v want two duplicate flaky entries", logs[1].Channels)
	}
	if got := m.ChannelHits("dup-ok"); got != 2 {
		t.Errorf("dup-ok server entries=%d want 2", got)
	}
	if got := m.ChannelHits("dup-flaky"); got != 4 {
		t.Errorf("dup-flaky server entries=%d want 4 (2 per attempt)", got)
	}
	if got := m.ChannelHits("dup-perm"); got != 1 {
		t.Errorf("dup-perm server entries=%d want 1", got)
	}
}

// A8: when every channel fails with a non-retryable error, no second request
// is made and OnAttemptErr is never called.
func runAllPermanentNoSecondRequest(t *testing.T) {
	t.Helper()
	m := acceptance.NewScriptedMock(t)
	chs := []string{"bad-a", "bad-b", "bad-c"}
	for _, ch := range chs {
		m.SetScript(ch, acceptance.Perm(102, "unknown channel"))
	}
	c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 4, MaxBatchSize: 4})
	var onAttemptCalls atomic.Int32
	opts := gocent.BroadcastRetryOptions{
		MaxAttempts: 5,
		OnAttemptErr: func(context.Context, gocent.BroadcastAttempt) error {
			onAttemptCalls.Add(1)
			return nil
		},
	}
	res, err := c.BroadcastWithRetry(t.Context(), broadcastReq(chs, "perm-key"), opts)
	var be *gocent.BroadcastFailedChannelsError
	if !errors.As(err, &be) || len(be.Failed) != 3 {
		t.Fatalf("err=%v want BE with 3 permanent failures", err)
	}
	if gocent.Retryable(err) {
		t.Errorf("all-permanent error must not be retryable")
	}
	if onAttemptCalls.Load() != 0 {
		t.Errorf("OnAttemptErr called %d times; a non-retryable-only failure must stop before the wait", onAttemptCalls.Load())
	}
	if logs := m.Broadcasts(); len(logs) != 1 {
		t.Errorf("broadcast dispatches=%d want exactly 1 (A8: no second request)", len(logs))
	}
	if res.Attempts != 1 {
		t.Errorf("result Attempts=%d want 1", res.Attempts)
	}
	for i, cr := range res.Channels {
		if cr.Attempts != 1 || !errors.Is(cr.Err, gocent.ErrUnknownChannel) {
			t.Errorf("channel %s: %+v", chs[i], cr)
		}
	}
}

// A10 under load: the same per-call script converges identically with
// AutoBatch off and on, while the on mode really groups broadcast commands
// into automatic batches.
func runConcurrentParity(t *testing.T) {
	t.Helper()
	const workers = 16
	const perCall = 20
	for _, auto := range []gocent.AutoBatch{{}, {MaxInFlight: 8, MaxBatchSize: 8}} {
		mode := "autobatch-off"
		if auto.MaxInFlight > 0 {
			mode = "autobatch-on"
		}
		t.Run(mode, func(t *testing.T) {
			m := acceptance.NewScriptedMock(t)
			type job struct {
				chs []string
				key string
			}
			jobs := make([]job, workers)
			for w := range workers {
				chs := make([]string, perCall)
				for j := range perCall {
					ch := fmt.Sprintf("w%02d-c%02d", w, j)
					chs[j] = ch
					if j%3 == 0 { // about a third fail temporarily once
						m.SetScript(ch, acceptance.Temp(), acceptance.OK())
					}
				}
				jobs[w] = job{chs: chs, key: fmt.Sprintf("parity-%d", w)}
			}
			c := newAcceptClient(t, m, auto)
			var wg sync.WaitGroup
			errs := make([]error, workers)
			ress := make([]gocent.BroadcastResult, workers)
			start := make(chan struct{})
			for w := range workers {
				wg.Add(1)
				go func(w int) {
					defer wg.Done()
					<-start
					ress[w], errs[w] = c.BroadcastWithRetry(context.Background(), broadcastReq(jobs[w].chs, jobs[w].key), fastRetryOpts())
				}(w)
			}
			close(start)
			wg.Wait()

			var viaBatch int
			for _, l := range m.Broadcasts() {
				if l.ViaBatch {
					viaBatch++
				}
			}
			if auto.MaxInFlight > 0 && viaBatch == 0 {
				t.Errorf("AutoBatch on but no broadcast command traveled in an automatic batch")
			}
			for w := range workers {
				if errs[w] != nil {
					t.Errorf("worker %d: %v", w, errs[w])
					continue
				}
				r := ress[w]
				if len(r.Channels) != perCall {
					t.Fatalf("worker %d: %d channel results, want %d", w, len(r.Channels), perCall)
				}
				for j, ch := range jobs[w].chs {
					cr := r.Channels[j]
					wantAttempts := 1
					if j%3 == 0 {
						wantAttempts = 2
					}
					if cr.Err != nil || cr.Attempts != wantAttempts || m.ChannelHits(ch) != wantAttempts {
						t.Errorf("worker %d channel %s: Err=%v Attempts=%d hits=%d want nil/%d/%d",
							w, ch, cr.Err, cr.Attempts, m.ChannelHits(ch), wantAttempts, wantAttempts)
					}
				}
			}
			t.Logf("%s: %d broadcast commands carried, %d via automatic batch", mode, len(m.Broadcasts()), viaBatch)
		})
	}
}

// TestBroadcastRetryBudget is A4: 200 channels with exactly 30% first-attempt
// temporary failures, 16 concurrent callers, AutoBatch cap 8. Each measured
// call is a full BroadcastWithRetry with the library's default one-retry
// jittered wait. P95 must be <= 800ms and P99 <= 2s on the local mock.
//
// The task's probe runs it with -count=5.
func TestBroadcastRetryBudget(t *testing.T) {
	const calls = 160
	const workers = 16
	const nCh = 200

	m := acceptance.NewScriptedMock(t)
	// A small per-request latency keeps the eight in-flight slots busy long
	// enough for the other eight concurrent callers to queue and form batches,
	// as a real loopback mock with scripted behavior would.
	m.SetDelay(2 * time.Millisecond)
	budgetChannel := func(k, j int) string { return fmt.Sprintf("budget-k%03d-c%03d", k, j) }
	for k := range calls {
		for j := range nCh {
			if j%10 < 3 { // exactly 60 of 200 = 30%
				m.SetScript(budgetChannel(k, j), acceptance.Temp(), acceptance.OK())
			}
		}
	}
	c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 8, MaxBatchSize: 8})

	var (
		wg        sync.WaitGroup
		sem       = make(chan struct{}, workers)
		start     = make(chan struct{})
		latencies = make([]time.Duration, calls)
		failed    atomic.Int32
	)
	for k := range calls {
		wg.Add(1)
		go func(k int) {
			defer wg.Done()
			<-start
			sem <- struct{}{}
			defer func() { <-sem }()

			chs := make([]string, nCh)
			for j := range nCh {
				chs[j] = budgetChannel(k, j)
			}
			t0 := time.Now()
			// Zero options: MaxAttempts defaults to 2 and the wait to the
			// documented jittered 100ms base backoff.
			res, err := c.BroadcastWithRetry(context.Background(), broadcastReq(chs, fmt.Sprintf("budget-key-%d", k)), gocent.BroadcastRetryOptions{})
			latencies[k] = time.Since(t0)
			if err != nil {
				t.Errorf("call %d: %v", k, err)
				failed.Add(1)
				return
			}
			if len(res.Channels) != nCh {
				t.Errorf("call %d: %d results want %d", k, len(res.Channels), nCh)
				failed.Add(1)
				return
			}
			for j, ch := range chs {
				cr := res.Channels[j]
				want := 1
				if j%10 < 3 {
					want = 2
				}
				if cr.Err != nil || cr.Attempts != want || m.ChannelHits(ch) != want {
					t.Errorf("call %d ch %s: Err=%v Attempts=%d hits=%d want nil/%d/%d",
						k, ch, cr.Err, cr.Attempts, m.ChannelHits(ch), want, want)
					failed.Add(1)
				}
			}
		}(k)
	}
	close(start)
	wg.Wait()
	if failed.Load() != 0 {
		t.Fatalf("%d budget calls failed convergence", failed.Load())
	}

	sorted := append([]time.Duration(nil), latencies...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	p50 := percentile(sorted, 0.50)
	p95 := percentile(sorted, 0.95)
	p99 := percentile(sorted, 0.99)
	maxLat := sorted[len(sorted)-1]
	var viaBatch int
	for _, l := range m.Broadcasts() {
		if l.ViaBatch {
			viaBatch++
		}
	}
	t.Logf("budget: n=%d workers=%d channels=%d temp=30%% p50=%v p95=%v p99=%v max=%v batch-commands=%d/%d",
		calls, workers, nCh, p50, p95, p99, maxLat, viaBatch, len(m.Broadcasts()))
	if p95 > 800*time.Millisecond {
		t.Errorf("P95=%v exceeds the 800ms budget", p95)
	}
	if p99 > 2*time.Second {
		t.Errorf("P99=%v exceeds the 2s budget", p99)
	}
	if viaBatch == 0 {
		t.Errorf("budget run never used an automatic batch")
	}
}

// TestAutoBatchCloseDrain is A3/A6: with calls queued behind the in-flight
// cap, Close must not silently drop anything. Queued calls are sent and get
// their results as Close drains (the library's documented design), Close
// returns within the 5s drain budget, calls started after Close get
// ErrClosed, and a caller which gives up while still queued gets an explicit
// "before it was sent" error and never reaches the server.
//
// The task's probe runs it under -race with -count=10.
func TestAutoBatchCloseDrain(t *testing.T) {
	t.Run("queued-calls-sent-as-close-drains", func(t *testing.T) {
		m := acceptance.NewScriptedMock(t)
		gate := make(chan struct{})
		m.SetGate(gate)
		c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 4, MaxBatchSize: 8}, withRequestTimeout(30*time.Second))

		const n = 32
		var wg sync.WaitGroup
		errs := make([]error, n)
		start := make(chan struct{})
		for i := range n {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				_, errs[i] = c.Publish(context.Background(), gocent.PublishRequest{
					Channel: fmt.Sprintf("drain-%02d", i),
					Data:    testData,
				})
			}(i)
		}
		close(start)
		if !m.WaitInFlight(4, 5*time.Second) {
			t.Fatalf("mock in flight = %d, want 4 (the cap)", m.InFlight())
		}
		// Let the remaining callers encode and queue behind the four held
		// requests. The repository's own drain tests use the same settle.
		time.Sleep(500 * time.Millisecond)

		closeDone := make(chan error, 1)
		closeStart := time.Now()
		go func() { closeDone <- c.Close(context.Background()) }()
		time.Sleep(50 * time.Millisecond) // let Close mark the client closed
		close(gate)                       // release the held requests -> drain

		select {
		case err := <-closeDone:
			drain := time.Since(closeStart)
			if err != nil {
				t.Fatalf("Close: %v", err)
			}
			t.Logf("Close drained queued calls in %v (budget 5s)", drain)
			if drain > 5*time.Second {
				t.Errorf("Close drain took %v, over the 5s budget", drain)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Close did not return within 5s after releasing the gate")
		}
		wg.Wait()

		succeeded, closed := 0, 0
		for i, err := range errs {
			switch {
			case err == nil:
				succeeded++
			case errors.Is(err, gocent.ErrClosed):
				closed++
			default:
				t.Errorf("call %d ended with an unexpected error: %v", i, err)
			}
		}
		t.Logf("drain outcomes: %d succeeded, %d ErrClosed", succeeded, closed)
		if succeeded < n-4 {
			t.Errorf("only %d/%d accepted calls got results; queued calls must be sent or get an explicit error", succeeded, n)
		}
		for i := range n {
			if hits := m.ChannelHits(fmt.Sprintf("drain-%02d", i)); hits != 1 {
				t.Errorf("drain-%02d reached the mock %d times, want exactly 1", i, hits)
			}
		}
	})

	t.Run("call-after-close-is-ErrClosed", func(t *testing.T) {
		m := acceptance.NewScriptedMock(t)
		c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 2})
		if err := c.Close(t.Context()); err != nil {
			t.Fatalf("Close: %v", err)
		}
		_, err := c.Publish(t.Context(), gocent.PublishRequest{Channel: "late", Data: testData})
		if !errors.Is(err, gocent.ErrClosed) {
			t.Errorf("Publish after Close: %v, want gocent.ErrClosed", err)
		}
	})

	t.Run("cancel-while-queued-is-explicit", func(t *testing.T) {
		m := acceptance.NewScriptedMock(t)
		gate := make(chan struct{})
		m.SetGate(gate)
		c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 1, MaxBatchSize: 8})

		firstErr := make(chan error, 1)
		go func() {
			_, err := c.Publish(context.Background(), gocent.PublishRequest{Channel: "held", Data: testData})
			firstErr <- err
		}()
		if !m.WaitInFlight(1, 5*time.Second) {
			t.Fatalf("held request in flight = %d, want 1", m.InFlight())
		}
		time.Sleep(100 * time.Millisecond)

		const queued = 4
		type waiter struct {
			cancel context.CancelFunc
			err    error
		}
		waiters := make([]*waiter, queued)
		var wg sync.WaitGroup
		for i := range queued {
			ctx, cancel := context.WithCancel(context.Background())
			w := &waiter{cancel: cancel}
			waiters[i] = w
			wg.Add(1)
			go func(i int, w *waiter) {
				defer wg.Done()
				_, w.err = c.Publish(ctx, gocent.PublishRequest{Channel: fmt.Sprintf("q-%d", i), Data: testData})
			}(i, w)
		}
		time.Sleep(300 * time.Millisecond)
		for _, w := range waiters {
			w.cancel()
		}
		wg.Wait()

		for i, w := range waiters {
			if w.err == nil {
				t.Errorf("queued call %d returned nil after cancel; want an explicit error", i)
				continue
			}
			if !errors.Is(w.err, context.Canceled) {
				t.Errorf("queued call %d: %v, want context.Canceled", i, w.err)
			}
			if !strings.Contains(w.err.Error(), "before it was sent") {
				t.Errorf("queued call %d: %q, want the explicit 'before it was sent' close/cancel marker", i, w.err.Error())
			}
		}
		if got := m.RequestCount(); got != 1 {
			t.Errorf("mock received %d HTTP requests after canceling queued calls, want only the held one", got)
		}

		close(gate)
		select {
		case err := <-firstErr:
			if err != nil {
				t.Errorf("held call after gate release: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("held call did not finish after gate release")
		}
		if err := c.Close(context.Background()); err != nil {
			t.Fatalf("final Close: %v", err)
		}
	})
}

// TestBroadcastRetryCancel is A9: canceling the call context while the
// retry wait is running returns promptly, no further attempt is sent, and the
// conclusions of the channels already sent in the first attempt are kept.
//
// The task's probe runs it with -count=20.
func TestBroadcastRetryCancel(t *testing.T) {
	m := acceptance.NewScriptedMock(t)
	m.SetScript("keep", acceptance.OK())
	m.SetScript("flake-1", acceptance.Temp(), acceptance.OK())
	m.SetScript("flake-2", acceptance.Temp(), acceptance.OK())
	c := newAcceptClient(t, m, gocent.AutoBatch{})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var once sync.Once
	waitStarted := make(chan struct{})
	opts := gocent.BroadcastRetryOptions{
		MaxAttempts: 5,
		OnAttemptErr: func(cctx context.Context, _ gocent.BroadcastAttempt) error {
			once.Do(func() { close(waitStarted) })
			return gocent.Wait(cctx, time.Hour) // long wait, canceled below
		},
	}

	type outcome struct {
		res gocent.BroadcastResult
		err error
	}
	done := make(chan outcome, 1)
	go func() {
		res, err := c.BroadcastWithRetry(ctx, broadcastReq([]string{"keep", "flake-1", "flake-2"}, ""), opts)
		done <- outcome{res: res, err: err}
	}()

	select {
	case <-waitStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("OnAttemptErr was never called: the first attempt did not fail as scripted")
	}
	cancelAt := time.Now()
	cancel()

	select {
	case o := <-done:
		if elapsed := time.Since(cancelAt); elapsed > 2*time.Second {
			t.Errorf("BroadcastWithRetry returned after %v following cancel; want prompt return", elapsed)
		}
		if !errors.Is(o.err, context.Canceled) {
			t.Errorf("err = %v, want it to wrap context.Canceled", o.err)
		}
		var be *gocent.BroadcastFailedChannelsError
		if !errors.As(o.err, &be) || len(be.Failed) != 2 {
			t.Errorf("err = %v, want a BroadcastFailedChannelsError listing the two temporary channels", o.err)
		}
		if len(o.res.Channels) != 3 || !o.res.Replied {
			t.Fatalf("result = %+v, want 3 channels with Replied=true", o.res)
		}
		keep := o.res.Channels[0]
		if keep.Channel != "keep" || keep.Err != nil || keep.Attempts != 1 {
			t.Errorf("already-sent channel 'keep' conclusion lost: %+v", keep)
		}
		for idx, name := range []string{"flake-1", "flake-2"} {
			cr := o.res.Channels[idx+1]
			var apiErr *gocent.Error
			if cr.Channel != name || cr.Err == nil || !errors.As(cr.Err, &apiErr) || apiErr.Code != 100 || cr.Attempts != 1 {
				t.Errorf("%s conclusion not preserved: %+v", name, cr)
			}
		}
		if logs := m.Broadcasts(); len(logs) != 1 {
			t.Errorf("broadcast dispatches = %d, want exactly the first attempt after cancellation", len(logs))
		}
	case <-time.After(5 * time.Second):
		t.Fatal("BroadcastWithRetry did not return after context cancellation")
	}
}

// TestAutoBatchQueueMemory is A5: 1000 calls parked in the automatic-batch
// queue while eight requests occupy the in-flight cap. The live heap increment
// attributable to the queued calls (goroutine stacks, queued structs, done
// channels and encoded commands included) must stay under 64MiB.
func TestAutoBatchQueueMemory(t *testing.T) {
	const queued = 1000
	m := acceptance.NewScriptedMock(t)
	gate := make(chan struct{})
	m.SetGate(gate)
	c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 8, MaxBatchSize: queued}, withRequestTimeout(30*time.Second))

	// Baseline after the client and mock exist; two GCs make the heap reading
	// stable. RSS is the resident-set increment the budget speaks of.
	runtime.GC()
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	rssBefore := residentBytes()

	var wg sync.WaitGroup
	start := make(chan struct{})
	errs := make([]error, queued)
	for i := range queued {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			_, errs[i] = c.Publish(context.Background(), gocent.PublishRequest{
				Channel: fmt.Sprintf("mem-%04d", i),
				Data:    testData,
			})
		}(i)
	}
	close(start)
	if !m.WaitInFlight(8, 5*time.Second) {
		t.Fatalf("mock in flight = %d, want 8", m.InFlight())
	}
	// All remaining callers have encoded and enqueued by now.
	time.Sleep(750 * time.Millisecond)

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	rssAfter := residentBytes()
	heapDelta := memBytesDelta(before.HeapAlloc, after.HeapAlloc)
	sysDelta := memBytesDelta(before.Sys, after.Sys)
	var rssDelta int64 = -1
	if rssBefore > 0 && rssAfter > 0 {
		rssDelta = rssAfter - rssBefore
	}
	t.Logf("1000 queued calls: RSS delta=%.2f MiB (before %.1f / after %.1f MiB), HeapAlloc delta=%.2f MiB (live %.1f MiB), Sys delta=%.2f MiB, race=%v, max mock in-flight=%d",
		float64(rssDelta)/mebi, float64(rssBefore)/mebi, float64(rssAfter)/mebi,
		float64(heapDelta)/mebi, float64(after.HeapAlloc)/mebi, float64(sysDelta)/mebi,
		acceptance.RaceEnabled, m.MaxInFlightObserved())
	if rssDelta > 64*mebi {
		t.Errorf("resident-set increment %d bytes (%.1f MiB) exceeds the 64 MiB budget", rssDelta, float64(rssDelta)/mebi)
	}
	if heapDelta > 64*mebi {
		t.Errorf("queued-call live heap increment %d bytes (%.1f MiB) exceeds the 64 MiB budget", heapDelta, float64(heapDelta)/mebi)
	}

	close(gate)
	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("1000 queued calls did not finish after releasing the gate")
	}
	for i, err := range errs {
		if err != nil {
			t.Errorf("queued call %d: %v", i, err)
		}
	}
	if err := c.Close(context.Background()); err != nil {
		t.Fatalf("Close after memory run: %v", err)
	}
}

// TestAutoBatchBatchWholeFailure covers H1/I1: when the automatic batch that
// carries several concurrent broadcast attempts fails as a whole (HTTP 503
// before any command runs), every carried BroadcastWithRetry treats its
// channels as unanswered, retries all of them with the same key, and converges
// with the attempt counts merged per position - no channel is left failed and
// no reply is mixed between callers.
func TestAutoBatchBatchWholeFailure(t *testing.T) {
	m := acceptance.NewScriptedMock(t)
	m.SetDelay(20 * time.Millisecond) // let all queued callers join the first batch
	m.FailNextBatches(1)              // the first /api/batch answers 503 whole
	const workers = 4
	for w := range workers {
		m.SetScript(fmt.Sprintf("h1-%d-ok", w), acceptance.OK())
	}
	c := newAcceptClient(t, m, gocent.AutoBatch{MaxInFlight: 1, MaxBatchSize: 8}, withRequestTimeout(30*time.Second))

	var wg sync.WaitGroup
	errs := make([]error, workers)
	ress := make([]gocent.BroadcastResult, workers)
	start := make(chan struct{})
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			<-start
			chs := []string{fmt.Sprintf("h1-%d-ok", w)}
			ress[w], errs[w] = c.BroadcastWithRetry(context.Background(), broadcastReq(chs, fmt.Sprintf("h1-key-%d", w)), fastRetryOpts())
		}(w)
	}
	close(start)
	wg.Wait()

	var batch503 int
	for _, r := range m.Requests() {
		if strings.HasSuffix(r.Path, "/batch") && r.StatusCode == http.StatusServiceUnavailable {
			batch503++
		}
	}
	if batch503 != 1 {
		t.Errorf("batch 503 responses = %d, want exactly 1", batch503)
	}
	attemptsOne, attemptsTwo := 0, 0
	for w := range workers {
		if errs[w] != nil {
			t.Errorf("worker %d: %v", w, errs[w])
			continue
		}
		cr := ress[w].Channels[0]
		if cr.Err != nil {
			t.Errorf("worker %d channel did not converge: %+v", w, cr)
			continue
		}
		switch cr.Attempts {
		case 1:
			attemptsOne++
		case 2:
			attemptsTwo++
		default:
			t.Errorf("worker %d Attempts=%d, want 1 (lone first wave) or 2 (failed batch then retry)", w, cr.Attempts)
		}
		if hits := m.ChannelHits(fmt.Sprintf("h1-%d-ok", w)); hits != 1 {
			t.Errorf("worker %d channel processed %d times by the mock, want 1 (the 503 batch ran no command)", w, hits)
		}
	}
	t.Logf("H1: workers with 1 client attempt=%d, with 2 attempts (whole-batch failure retried)=%d", attemptsOne, attemptsTwo)
	if attemptsOne != 1 || attemptsTwo != workers-1 {
		t.Errorf("expected exactly 1 lone first-wave call and %d retried batch callers, got %d/%d", workers-1, attemptsOne, attemptsTwo)
	}
}

// BenchmarkBroadcastRetry measures one full converge-and-retry broadcast with
// 200 channels (30% temporary first failures) through the real client and
// mock; each iteration uses fresh unique channels so the script always
// exercises one retry.
func BenchmarkBroadcastRetry(b *testing.B) {
	m := acceptance.NewScriptedMock(b)
	var seq atomic.Int64
	m.SetPolicy(func(ch string, encounter int) acceptance.Outcome {
		_, suffix, ok := strings.Cut(ch, "-c")
		if !ok {
			return acceptance.OK()
		}
		j, err := strconv.Atoi(suffix)
		if err != nil {
			return acceptance.OK()
		}
		if j%10 < 3 && encounter == 0 {
			return acceptance.Temp()
		}
		return acceptance.OK()
	})
	c := newAcceptClient(b, m, gocent.AutoBatch{MaxInFlight: 8, MaxBatchSize: 8})
	opts := gocent.BroadcastRetryOptions{
		MaxAttempts: 2,
		OnAttemptErr: func(ctx context.Context, _ gocent.BroadcastAttempt) error {
			return gocent.Wait(ctx, 2*time.Millisecond)
		},
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n := seq.Add(1)
		chs := make([]string, 200)
		for j := range chs {
			chs[j] = fmt.Sprintf("bench-b%06d-c%03d", n, j)
		}
		res, err := c.BroadcastWithRetry(context.Background(), broadcastReq(chs, fmt.Sprintf("bench-key-%d", n)), opts)
		if err != nil {
			b.Fatalf("BroadcastWithRetry: %v", err)
		}
		for j, cr := range res.Channels {
			if cr.Err != nil {
				b.Fatalf("channel %d: %v", j, cr.Err)
			}
			want := 1
			if j%10 < 3 {
				want = 2
			}
			if cr.Attempts != want {
				b.Fatalf("channel %d Attempts=%d want %d", j, cr.Attempts, want)
			}
		}
	}
}
