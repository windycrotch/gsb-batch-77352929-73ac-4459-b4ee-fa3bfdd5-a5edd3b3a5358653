package backend

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/b0bbywan/go-odio-api/events"
)

// waitForSeq polls until the broadcaster has published at least seq events.
func waitForSeq(t *testing.T, b *Broadcaster, seq uint64) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for b.LatestSeq() < seq {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for seq %d (latest=%d, oldest=%d)", seq, b.LatestSeq(), b.OldestSeq())
		}
		time.Sleep(time.Millisecond)
	}
}

func drainCh(t *testing.T, ch <-chan events.Event, n int, timeout time.Duration) []events.Event {
	t.Helper()
	got := make([]events.Event, 0, n)
	deadline := time.Now().Add(timeout)
	for len(got) < n {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("drainCh: got %d/%d events: %+v", len(got), n, got)
		}
		select {
		case e, ok := <-ch:
			if !ok {
				t.Fatalf("drainCh: channel closed after %d events", len(got))
			}
			got = append(got, e)
		case <-time.After(remaining):
			t.Fatalf("drainCh: timed out after %d/%d events", len(got), n)
		}
	}
	return got
}

func TestBroadcaster_AssignsMonotonicSequence(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 8)
	b := NewBroadcaster(ctx, upstream)

	for i := 1; i <= 5; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: i}
	}
	waitForSeq(t, b, 5)

	if got := b.LatestSeq(); got != 5 {
		t.Errorf("LatestSeq = %d, want 5", got)
	}
	if got := b.OldestSeq(); got != 1 {
		t.Errorf("OldestSeq = %d, want 1", got)
	}

	ch := b.Subscribe()
	defer b.Unsubscribe(ch)
	// Live subscriber only sees future events.
	upstream <- events.Event{Type: events.TypeServiceUpdated, Data: 6}
	evs := drainCh(t, ch, 1, time.Second)
	if evs[0].Seq != 6 {
		t.Errorf("live event Seq = %d, want 6", evs[0].Seq)
	}
}

func TestBroadcaster_SubscribeAfter_ReplaysMissedHistory(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 16)
	b := NewBroadcasterWithHistory(ctx, upstream, 64)

	for i := 1; i <= 5; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: fmt.Sprintf("state-%d", i)}
	}
	waitForSeq(t, b, 5)

	ch := b.SubscribeAfter(nil, 2)
	defer b.Unsubscribe(ch)

	got := drainCh(t, ch, 3, time.Second)
	for i, e := range got {
		wantSeq := uint64(3 + i)
		if e.Seq != wantSeq {
			t.Errorf("replayed event %d: Seq = %d, want %d", i, e.Seq, wantSeq)
		}
		if e.Data != fmt.Sprintf("state-%d", wantSeq) {
			t.Errorf("replayed event %d: Data = %v, want state-%d", i, e.Data, wantSeq)
		}
	}
}

func TestBroadcaster_SubscribeAfter_ReplayThenLiveIsContiguous(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 32)
	b := NewBroadcaster(ctx, upstream)

	for i := 1; i <= 3; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: i}
	}
	waitForSeq(t, b, 3)

	// Resume after seq 1: replay 2,3, then receive live 4,5.
	ch := b.SubscribeAfter(nil, 1)
	defer b.Unsubscribe(ch)

	replayed := drainCh(t, ch, 2, time.Second)
	if replayed[0].Seq != 2 || replayed[1].Seq != 3 {
		t.Fatalf("replay seqs = %d,%d want 2,3", replayed[0].Seq, replayed[1].Seq)
	}

	for i := 4; i <= 5; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: i}
	}
	live := drainCh(t, ch, 2, time.Second)
	if live[0].Seq != 4 || live[1].Seq != 5 {
		t.Fatalf("live seqs = %d,%d want 4,5", live[0].Seq, live[1].Seq)
	}

	// The merged sequence delivered to this subscriber must be exactly 2..5.
	all := append(replayed, live...)
	seen := map[uint64]bool{}
	for _, e := range all {
		if seen[e.Seq] {
			t.Errorf("duplicate delivery of seq %d", e.Seq)
		}
		seen[e.Seq] = true
	}
	if len(seen) != 4 {
		t.Errorf("delivered %d distinct seqs, want 4", len(seen))
	}
}

func TestBroadcaster_SubscribeAfter_FilteredReplay(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 16)
	b := NewBroadcaster(ctx, upstream)

	upstream <- events.Event{Type: events.TypePlayerUpdated, Data: "p1"}
	upstream <- events.Event{Type: events.TypeServiceUpdated, Data: "s1"}
	upstream <- events.Event{Type: events.TypeAudioUpdated, Data: "a1"}
	upstream <- events.Event{Type: events.TypeServiceUpdated, Data: "s2"}
	waitForSeq(t, b, 4)

	serviceOnly := func(e events.Event) bool { return e.Type == events.TypeServiceUpdated }
	// Cursor 1 skips seq 1 (player); filtered replay keeps only the service events.
	ch := b.SubscribeAfter(serviceOnly, 1)
	defer b.Unsubscribe(ch)
	got := drainCh(t, ch, 2, time.Second)
	if got[0].Type != events.TypeServiceUpdated || got[0].Seq != 2 || got[0].Data != "s1" {
		t.Errorf("first filtered replay = %+v, want service s1 seq2", got[0])
	}
	if got[1].Type != events.TypeServiceUpdated || got[1].Seq != 4 || got[1].Data != "s2" {
		t.Errorf("second filtered replay = %+v, want service s2 seq4", got[1])
	}
}

// TestBroadcaster_20Subscribers_10Events_NoLossNoDuplicate is the core
// concurrency acceptance criterion: 20 concurrent subscribers and 10 state
// changes must each receive exactly the 10 events, once each, in order.
func TestBroadcaster_20Subscribers_10Events_NoLossNoDuplicate(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 64)
	b := NewBroadcaster(ctx, upstream)

	const clients = 20
	channels := make([]chan events.Event, clients)
	for i := range channels {
		channels[i] = b.SubscribeFunc(nil)
	}
	defer func() {
		for _, ch := range channels {
			b.Unsubscribe(ch)
		}
	}()

	// All subscriptions are registered before any event is published.
	if got := b.ClientCount(); got != clients {
		t.Fatalf("ClientCount = %d, want %d", got, clients)
	}

	const ops = 10
	for i := 1; i <= ops; i++ {
		upstream <- events.Event{
			Type: events.TypeServiceUpdated,
			Data: map[string]int{"revision": i},
		}
	}

	var wg sync.WaitGroup
	errCh := make(chan error, clients)
	for idx, ch := range channels {
		wg.Add(1)
		go func(idx int, ch chan events.Event) {
			defer wg.Done()
			seenSeq := map[uint64]bool{}
			seenRev := map[int]bool{}
			for want := uint64(1); want <= ops; want++ {
				select {
				case e := <-ch:
					if e.Seq != want {
						errCh <- fmt.Errorf("client %d: seq = %d, want %d (out of order/gap)", idx, e.Seq, want)
						return
					}
					if seenSeq[e.Seq] {
						errCh <- fmt.Errorf("client %d: duplicate seq %d", idx, e.Seq)
						return
					}
					seenSeq[e.Seq] = true
					data, ok := e.Data.(map[string]int)
					if !ok {
						errCh <- fmt.Errorf("client %d: unexpected data type %T", idx, e.Data)
						return
					}
					rev := data["revision"]
					if seenRev[rev] {
						errCh <- fmt.Errorf("client %d: duplicate revision %d", idx, rev)
						return
					}
					seenRev[rev] = true
				case <-time.After(3 * time.Second):
					errCh <- fmt.Errorf("client %d: timed out waiting for seq %d (got %d events)", idx, want, len(seenSeq))
					return
				}
			}
			// No further event may arrive for this client.
			select {
			case e := <-ch:
				errCh <- fmt.Errorf("client %d: unexpected extra event seq=%d", idx, e.Seq)
			case <-time.After(100 * time.Millisecond):
			}
		}(idx, ch)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		if err != nil {
			t.Error(err)
		}
	}
}

func TestBroadcaster_UnsubscribeClosesChannelAndRemovesClient(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event)
	b := NewBroadcaster(ctx, upstream)

	ch := b.Subscribe()
	if b.ClientCount() != 1 {
		t.Fatalf("ClientCount = %d, want 1", b.ClientCount())
	}
	b.Unsubscribe(ch)
	if b.ClientCount() != 0 {
		t.Fatalf("ClientCount after unsubscribe = %d, want 0", b.ClientCount())
	}
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("subscriber channel should be closed after Unsubscribe")
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for channel close")
	}

	// Idempotent: a second Unsubscribe must not panic (close of closed chan).
	b.Unsubscribe(ch)
}

func TestBroadcaster_CloseClosesAllSubscribers(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event)
	b := NewBroadcaster(ctx, upstream)

	ch1 := b.Subscribe()
	ch2 := b.SubscribeFunc(func(events.Event) bool { return true })
	b.Close()

	for i, ch := range []chan events.Event{ch1, ch2} {
		select {
		case _, ok := <-ch:
			if ok {
				t.Errorf("ch%d should be closed by Broadcaster.Close", i)
			}
		case <-time.After(time.Second):
			t.Errorf("ch%d not closed after Close", i)
		}
	}
	if b.ClientCount() != 0 {
		t.Errorf("ClientCount after Close = %d, want 0", b.ClientCount())
	}
	// Idempotent.
	b.Close()
	// Unsubscribe after Close is safe.
	b.Unsubscribe(ch1)
}

func TestBroadcaster_HistoryRingTrimsToCap(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := make(chan events.Event, 32)
	b := NewBroadcasterWithHistory(ctx, upstream, 5)

	for i := 1; i <= 10; i++ {
		upstream <- events.Event{Type: events.TypeServiceUpdated, Data: i}
	}
	waitForSeq(t, b, 10)

	if b.OldestSeq() != 6 {
		t.Errorf("OldestSeq = %d, want 6 (history capped at 5)", b.OldestSeq())
	}
	if b.LatestSeq() != 10 {
		t.Errorf("LatestSeq = %d, want 10", b.LatestSeq())
	}

	// Cursor 5 can still be replayed from the retained tail (6..10).
	ch := b.SubscribeAfter(nil, 5)
	defer b.Unsubscribe(ch)
	got := drainCh(t, ch, 5, time.Second)
	for i, e := range got {
		if e.Seq != uint64(6+i) {
			t.Errorf("trimmed replay[%d] seq = %d, want %d", i, e.Seq, 6+i)
		}
	}
}
