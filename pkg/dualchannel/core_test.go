package dualchannel

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMergeStateSemantics(t *testing.T) {
	tests := []struct {
		name           string
		meta           ChannelState
		e2ee           ChannelState
		wantEvent      string
		wantCredCh     Channel
		wantNotePart   string
		wantDetailPart string
	}{
		{
			name:      "both connected",
			meta:      ChannelState{Channel: ChannelMeta, Status: StatusConnected},
			e2ee:      ChannelState{Channel: ChannelE2EE, Status: StatusConnected},
			wantEvent: AccountConnected,
		},
		{
			name:           "meta connected and e2ee failed stays connected with note",
			meta:           ChannelState{Channel: ChannelMeta, Status: StatusConnected},
			e2ee:           ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Reason: "WAConnectError", Message: "socket closed"},
			wantEvent:      AccountConnected,
			wantNotePart:   "socket closed",
			wantDetailPart: "socket closed",
		},
		{
			name:         "meta connected and e2ee credential failure is not account creds",
			meta:         ChannelState{Channel: ChannelMeta, Status: StatusConnected},
			e2ee:         ChannelState{Channel: ChannelE2EE, Status: StatusBadCredentials, Reason: "WALoggedOut", Message: "logged out"},
			wantEvent:    AccountConnected,
			wantCredCh:   "",
			wantNotePart: "logged out",
		},
		{
			name:           "meta bad credentials is account bad credentials",
			meta:           ChannelState{Channel: ChannelMeta, Status: StatusBadCredentials, Reason: "MetaCookieRemoved", Message: "cookies removed"},
			e2ee:           ChannelState{Channel: ChannelE2EE, Status: StatusConnected},
			wantEvent:      AccountBadCredentials,
			wantCredCh:     ChannelMeta,
			wantDetailPart: "cookies removed",
		},
		{
			name:         "meta bad credentials wins over e2ee failure",
			meta:         ChannelState{Channel: ChannelMeta, Status: StatusBadCredentials, Reason: "MetaCookieRemoved"},
			e2ee:         ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Message: "wa down"},
			wantEvent:    AccountBadCredentials,
			wantCredCh:   ChannelMeta,
			wantNotePart: "wa down",
		},
		{
			name:           "meta transient reflects transient",
			meta:           ChannelState{Channel: ChannelMeta, Status: StatusTransient, Reason: "MetaTransientDisconnect"},
			e2ee:           ChannelState{Channel: ChannelE2EE, Status: StatusConnected},
			wantEvent:      AccountTransientDisconnect,
			wantDetailPart: "MetaTransientDisconnect",
		},
		{
			name:         "meta connecting reflects connecting even if e2ee failed",
			meta:         ChannelState{Channel: ChannelMeta, Status: StatusConnecting},
			e2ee:         ChannelState{Channel: ChannelE2EE, Status: StatusFailed, Message: "wa boom"},
			wantEvent:    AccountConnecting,
			wantNotePart: "wa boom",
		},
		{
			name:           "meta exhausted failure maps unknown error",
			meta:           ChannelState{Channel: ChannelMeta, Status: StatusFailed, Reason: "MetaConnectError", Message: "retries exhausted"},
			e2ee:           ChannelState{Channel: ChannelE2EE, Status: StatusConnecting},
			wantEvent:      AccountUnknownError,
			wantDetailPart: "retries exhausted",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := Merge(tc.meta, tc.e2ee)
			if got.Event != tc.wantEvent {
				t.Fatalf("event = %q, want %q (full: %+v)", got.Event, tc.wantEvent, got)
			}
			if got.CredentialChannel != tc.wantCredCh {
				t.Fatalf("credential channel = %q, want %q", got.CredentialChannel, tc.wantCredCh)
			}
			if tc.wantNotePart != "" && !strings.Contains(got.E2EENote, tc.wantNotePart) {
				t.Fatalf("E2EENote %q does not contain %q", got.E2EENote, tc.wantNotePart)
			}
			if tc.wantDetailPart != "" && !strings.Contains(got.Detail, tc.wantDetailPart) {
				t.Fatalf("Detail %q does not contain %q", got.Detail, tc.wantDetailPart)
			}
		})
	}
}

func TestMergerEpochFence(t *testing.T) {
	m := NewMerger()
	var mu sync.Mutex
	var events []AccountState
	m.AddListener(func(s AccountState) {
		mu.Lock()
		events = append(events, s)
		mu.Unlock()
	})

	// Generation 1 connects meta and e2ee.
	if r := m.Update(ChannelState{Channel: ChannelMeta, Status: StatusConnecting, Generation: 1}); !r.Accepted {
		t.Fatal("gen1 meta should be accepted")
	}
	if r := m.Update(ChannelState{Channel: ChannelMeta, Status: StatusConnected, Generation: 1}); !r.Accepted {
		t.Fatal("gen1 meta connected should be accepted")
	}
	if r := m.Update(ChannelState{Channel: ChannelE2EE, Status: StatusConnected, Generation: 1}); !r.Accepted {
		t.Fatal("gen1 e2ee connected should be accepted")
	}

	// New connection epoch 2 for meta.
	m.Update(ChannelState{Channel: ChannelMeta, Status: StatusConnecting, Generation: 2})
	m.Update(ChannelState{Channel: ChannelMeta, Status: StatusConnected, Generation: 2})

	// Late callbacks from the OLD generation 1 must be rejected for meta.
	for _, st := range []Status{StatusConnected, StatusFailed, StatusBadCredentials, StatusTransient} {
		r := m.Update(ChannelState{Channel: ChannelMeta, Status: st, Generation: 1, Reason: "old"})
		if r.Accepted || !r.Stale {
			t.Fatalf("old-gen meta update status=%v should be stale-rejected, got %+v", st, r)
		}
	}
	accepted, stale := m.Counters()
	if stale != 4 || accepted != 5 {
		t.Fatalf("counters accepted=%d stale=%d, want accepted=5 stale=4", accepted, stale)
	}

	snap := m.Snapshot()
	if snap.Meta.Generation != 2 || snap.Meta.Status != StatusConnected {
		t.Fatalf("meta snapshot must remain gen2 connected, got %+v", snap.Meta)
	}
	if snap.Event != AccountConnected {
		t.Fatalf("merged event = %s, want CONNECTED", snap.Event)
	}

	// E2EE old gen is still current (1); same-generation updates accepted.
	r := m.Update(ChannelState{Channel: ChannelE2EE, Status: StatusTransient, Generation: 1, Reason: "jitter"})
	if !r.Accepted {
		t.Fatal("same-generation e2ee update must be accepted")
	}
	snap = m.Snapshot()
	if snap.Event != AccountConnected || snap.E2EENote == "" {
		t.Fatalf("meta healthy + e2ee transient must merge CONNECTED with note, got event=%s note=%q", snap.Event, snap.E2EENote)
	}

	mu.Lock()
	n := len(events)
	mu.Unlock()
	if n != 6 { // 5 accepted before + 1 e2ee same-gen
		t.Fatalf("listener received %d snapshots, want 6", n)
	}

	// Reset clears fences.
	m.Reset()
	if m.Snapshot().Meta.Generation != 0 {
		t.Fatal("reset should clear generations")
	}
}

func TestCacheGateAndRateLimit(t *testing.T) {
	clock := NewManualClock(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	store := NewMemoryCacheStore()
	c := NewCacheCoordinator(CacheConfig{Enabled: true, MinWriteInterval: time.Minute, AccountID: "acct"}, clock, store)
	complete := Progress{InitialTableHandled: true, UnhandledTables: 0}

	// First eligible disconnect writes.
	if d := c.SaveOnDisconnect(context.Background(), complete, []byte("state-v1")); d != CacheSave {
		t.Fatalf("first save decision = %v, want save", d)
	}
	if store.PutCount() != 1 {
		t.Fatalf("put count = %d, want 1", store.PutCount())
	}
	if got, ok := store.Get("acct"); !ok || string(got) != "state-v1" {
		t.Fatalf("store state = %q ok=%v", got, ok)
	}

	// Repeated disconnect within the minute: rate limited, no new write.
	clock.Advance(30 * time.Second)
	if d := c.SaveOnDisconnect(context.Background(), complete, []byte("state-v2")); d != CacheRateLimited {
		t.Fatalf("second save decision = %v, want rate-limited", d)
	}
	if store.PutCount() != 1 {
		t.Fatalf("put count after rate limit = %d, want 1", store.PutCount())
	}

	// Progress incomplete: abandon cache and invalidate the stored one.
	d := c.SaveOnDisconnect(context.Background(), Progress{InitialTableHandled: false, UnhandledTables: 2}, []byte("x"))
	if d != CacheSkippedProgress {
		t.Fatalf("incomplete progress decision = %v, want skip-progress", d)
	}
	if store.DeleteCount() != 1 {
		t.Fatalf("delete count = %d, want 1", store.DeleteCount())
	}
	if _, ok := store.Get("acct"); ok {
		t.Fatal("stale cache should have been invalidated")
	}

	// Terminal failure: skip and invalidate too.
	d = c.SaveOnDisconnect(context.Background(), Progress{InitialTableHandled: true, UnhandledTables: 0, TerminalFailure: true}, []byte("y"))
	if d != CacheSkippedTerminal {
		t.Fatalf("terminal decision = %v, want skip-terminal", d)
	}
	if store.DeleteCount() != 2 {
		t.Fatalf("delete count = %d, want 2", store.DeleteCount())
	}

	// After the rate window elapses, a complete disconnect writes again.
	clock.Advance(31 * time.Second) // total 61s since first write
	if d := c.SaveOnDisconnect(context.Background(), complete, []byte("state-v3")); d != CacheSave {
		t.Fatalf("post-window save decision = %v, want save", d)
	}
	if store.PutCount() != 2 {
		t.Fatalf("put count = %d, want 2", store.PutCount())
	}
}

func TestCacheDisabledAndWriteFailureRollback(t *testing.T) {
	// Disabled coordinator never writes or deletes.
	store := NewMemoryCacheStore()
	c := NewCacheCoordinator(CacheConfig{Enabled: false, MinWriteInterval: time.Minute, AccountID: "a"}, RealClock{}, store)
	if d := c.SaveOnDisconnect(context.Background(), Progress{InitialTableHandled: true}, []byte("x")); d != CacheDisabled {
		t.Fatalf("decision = %v, want disabled", d)
	}
	if store.PutCount() != 0 || store.DeleteCount() != 0 {
		t.Fatalf("disabled coordinator touched store: puts=%d dels=%d", store.PutCount(), store.DeleteCount())
	}

	// Failing store rolls back the rate reservation so retry is allowed.
	clock := NewManualClock(time.Now())
	failStore := NewMemoryCacheStore()
	var fail atomic.Bool
	failStore.failPut = func(string) error {
		if fail.Load() {
			return errors.New("disk full")
		}
		return nil
	}
	c2 := NewCacheCoordinator(CacheConfig{Enabled: true, MinWriteInterval: time.Minute, AccountID: "a"}, clock, failStore)
	fail.Store(true)
	if d := c2.SaveOnDisconnect(context.Background(), Progress{InitialTableHandled: true, UnhandledTables: 0}, []byte("x")); d != CacheWriteFailed {
		t.Fatalf("decision = %v, want write-failed", d)
	}
	if c2.WriteCount() != 0 {
		t.Fatalf("write count should stay 0 on failure, got %d", c2.WriteCount())
	}
	fail.Store(false)
	if d := c2.SaveOnDisconnect(context.Background(), Progress{InitialTableHandled: true, UnhandledTables: 0}, []byte("y")); d != CacheSave {
		t.Fatalf("retry after failed write decision = %v, want save", d)
	}
	if c2.WriteCount() != 1 {
		t.Fatalf("write count = %d, want 1", c2.WriteCount())
	}
}

func TestCacheRealTimeBurstSingleWrite(t *testing.T) {
	// Literal acceptance condition: two disconnects in the same real minute
	// produce exactly one cache write.
	c := NewCacheCoordinator(DefaultCacheConfig("acct"), RealClock{}, NewMemoryCacheStore())
	p := Progress{InitialTableHandled: true, UnhandledTables: 0}
	if d := c.SaveOnDisconnect(context.Background(), p, []byte("a")); d != CacheSave {
		t.Fatalf("first = %v", d)
	}
	if d := c.SaveOnDisconnect(context.Background(), p, []byte("b")); d != CacheRateLimited {
		t.Fatalf("second immediate = %v, want rate-limited", d)
	}
	if c.WriteCount() != 1 {
		t.Fatalf("writes = %d, want 1", c.WriteCount())
	}
}

func TestMessageRedeliveryDedupAndOrder(t *testing.T) {
	ledger := NewMemoryProgressStore()
	sink := NewCountingSink()
	rc := NewRedeliveryCoordinator(ledger, sink)
	ctx := context.Background()

	// Pre-existing processed history (overlap window).
	ledger.MarkProcessed("c1-old-1")
	ledger.MarkProcessed("c1-old-2")

	batch := []Message{
		{ConvID: "c1", ID: "c1-new-2", Seq: 4},
		{ConvID: "c1", ID: "c1-old-1", Seq: 1}, // overlap, already processed
		{ConvID: "c1", ID: "c1-new-1", Seq: 3},
		{ConvID: "c1", ID: "c1-old-2", Seq: 2}, // overlap, already processed
		{ConvID: "c2", ID: "c2-new-1", Seq: 1},
	}
	m := rc.Replay(ctx, batch)
	if m.Delivered != 3 || m.Suppressed != 2 {
		t.Fatalf("metrics = %+v, want delivered=3 suppressed=2", m)
	}
	if sink.DuplicateCount() != 0 {
		t.Fatalf("duplicate sink calls = %d, want 0", sink.DuplicateCount())
	}
	calls := sink.Calls()
	// Per-conversation ordering must be seq order: c1-new-1(seq3) before c1-new-2(seq4).
	var c1Order []string
	for _, msg := range calls {
		if msg.ConvID == "c1" {
			c1Order = append(c1Order, msg.ID)
		}
	}
	if len(c1Order) != 2 || c1Order[0] != "c1-new-1" || c1Order[1] != "c1-new-2" {
		t.Fatalf("c1 delivery order = %v, want [c1-new-1 c1-new-2]", c1Order)
	}
	if !rc.AllDelivered() {
		t.Fatal("queue should be drained")
	}

	// Replaying the same window again must suppress everything.
	m2 := rc.Replay(ctx, batch)
	if m2.Delivered != 0 || m2.Suppressed != 5 {
		t.Fatalf("second replay metrics = %+v, want 0 delivered / 5 suppressed", m2)
	}
	if sink.CallCount() != 3 {
		t.Fatalf("sink calls = %d, want still 3", sink.CallCount())
	}
}

func TestMessageRedeliveryFailureRetryNoLoss(t *testing.T) {
	ledger := NewMemoryProgressStore()
	sink := NewCountingSink()
	sink.SetFailureOnce("x-2") // first attempt fails, retry succeeds
	rc := NewRedeliveryCoordinator(ledger, sink)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	batch := []Message{
		{ConvID: "c", ID: "x-1", Seq: 1},
		{ConvID: "c", ID: "x-2", Seq: 2},
		{ConvID: "c", ID: "x-3", Seq: 3},
	}
	m := rc.Replay(ctx, batch)
	// x-1 delivered; x-2 fails and blocks c ordering; x-3 stays queued behind.
	if m.Delivered != 1 || m.Failed != 1 {
		t.Fatalf("initial metrics = %+v, want delivered=1 failed=1", m)
	}
	if rc.PendingCount() != 2 {
		t.Fatalf("pending = %d, want 2 (x-2 head + x-3)", rc.PendingCount())
	}
	deadline := time.Now().Add(2 * time.Second)
	if !rc.DrainUntil(ctx, deadline, 5*time.Millisecond) {
		t.Fatal("DrainUntil did not drain all messages")
	}
	if sink.DuplicateCount() != 0 {
		t.Fatalf("duplicates = %d, want 0 (failed call never marked)", sink.DuplicateCount())
	}
	for _, id := range []string{"x-1", "x-2", "x-3"} {
		if sink.CountFor(id) != 1 {
			t.Fatalf("message %s sink count = %d, want 1", id, sink.CountFor(id))
		}
		if !ledger.Processed(id) {
			t.Fatalf("message %s not marked processed", id)
		}
	}
}

func TestBoundaryAmbiguousInFlightAtMostOneDuplicate(t *testing.T) {
	// Model the crash window: a message was handed downstream but its progress
	// marker was not durable (Unmark). On reconnect replay it is redelivered
	// exactly once more -> at most 1 duplicate, matching the acceptance bound.
	ledger := NewMemoryProgressStore()
	sink := NewCountingSink()
	rc := NewRedeliveryCoordinator(ledger, sink)
	ctx := context.Background()

	first := []Message{{ConvID: "c", ID: "boundary", Seq: 1}, {ConvID: "c", ID: "ok", Seq: 2}}
	rc.Replay(ctx, first)
	if sink.CountFor("boundary") != 1 {
		t.Fatal("boundary should be delivered once initially")
	}
	// Simulate lost progress record for the in-flight boundary message.
	ledger.Unmark("boundary")

	// Reconnect replay window overlaps both messages.
	replay := []Message{
		{ConvID: "c", ID: "boundary", Seq: 1},
		{ConvID: "c", ID: "ok", Seq: 2},
		{ConvID: "c", ID: "after", Seq: 3},
	}
	m := rc.Replay(ctx, replay)
	if m.Delivered != 2 { // boundary redelivered + after new; ok suppressed
		t.Fatalf("replay delivered = %d, want 2", m.Delivered)
	}
	if sink.DuplicateCount() != 1 {
		t.Fatalf("duplicate count = %d, want exactly 1", sink.DuplicateCount())
	}
	if sink.CountFor("boundary") != 2 {
		t.Fatalf("boundary count = %d, want 2", sink.CountFor("boundary"))
	}
	if sink.CountFor("ok") != 1 {
		t.Fatalf("ok count = %d, want 1 (ledger suppresses)", sink.CountFor("ok"))
	}
}

func TestGateSingleFlightAndCancelDrain(t *testing.T) {
	gate := NewReconnectGate(nil)
	ctx := context.Background()

	// First trigger wins and stays active until Finish.
	first := gate.Trigger(ctx)
	if !first.Won || first.RunID != 1 || first.Epoch != 1 {
		t.Fatalf("first trigger = %+v, want win run1 epoch1", first)
	}
	// Concurrent triggers while active all return immediately.
	for i := 0; i < 16; i++ {
		r := gate.Trigger(ctx)
		if r.Won {
			t.Fatalf("trigger %d unexpectedly won while run active", i)
		}
	}
	if gate.Wins() != 1 || gate.Skips() != 16 {
		t.Fatalf("stats wins=%d skips=%d", gate.Wins(), gate.Skips())
	}

	// Spawn a backoff-style worker that must exit on cancel.
	wg := gate.Workers()
	var writes atomic.Int64
	wg.Go(func() {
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
	time.Sleep(2 * time.Millisecond)
	deadline := time.Now().Add(2 * time.Second)
	for writes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	if writes.Load() == 0 {
		t.Fatal("worker should have written before cancel")
	}
	drained := gate.Cancel(true, time.Second)
	if !drained {
		t.Fatal("Cancel did not wait for worker to exit")
	}
	a := writes.Load()
	time.Sleep(20 * time.Millisecond)
	if b := writes.Load(); b != a {
		t.Fatalf("worker kept writing after cancel: %d -> %d", a, b)
	}
	gate.Finish(first.RunID)

	// After finish, a new trigger wins again (mutex released).
	second := gate.Trigger(ctx)
	if !second.Won || second.RunID != 2 {
		t.Fatalf("post-finish trigger = %+v, want win run2", second)
	}
	gate.Finish(second.RunID)

	// Multi-round burst: every round gets exactly one effective run.
	g2 := NewReconnectGate(nil)
	for round := 0; round < 5; round++ {
		var wg sync.WaitGroup
		res := make([]TriggerResult, 16)
		start := make(chan struct{})
		for i := 0; i < 16; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				<-start
				res[i] = g2.Trigger(ctx)
			}(i)
		}
		close(start)
		wg.Wait()
		var winner TriggerResult
		wins := 0
		for _, r := range res {
			if r.Won {
				wins++
				winner = r
			}
		}
		if wins != 1 {
			t.Fatalf("round %d: wins=%d, want 1", round, wins)
		}
		g2.Finish(winner.RunID)
	}
	if g2.Wins() != 5 || g2.Skips() != 75 {
		t.Fatalf("multi-round stats wins=%d skips=%d, want 5/75", g2.Wins(), g2.Skips())
	}
}

func TestEventLogWaitForEvent(t *testing.T) {
	log := NewEventLog()
	go func() {
		time.Sleep(20 * time.Millisecond)
		log.Record(AccountState{Event: AccountConnected, Sequence: 1, At: time.Now()})
	}()
	rec, ok := log.WaitForEvent(time.Now().Add(time.Second), func(e EventRecord) bool { return e.Event == AccountConnected })
	if !ok {
		t.Fatal("expected to observe CONNECTED event")
	}
	if rec.Event != AccountConnected {
		t.Fatalf("unexpected record %+v", rec)
	}
}
