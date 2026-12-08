package backend

import (
	"context"
	"sync"

	"github.com/b0bbywan/go-odio-api/events"
	"github.com/b0bbywan/go-odio-api/logger"
)

// DefaultHistorySize is the number of sequenced events retained for replay
// after a client reconnects. The bus carries low-rate state changes, so the
// buffer covers far more than any realistic disconnect gap; replaying a full
// batch is a handful of channel sends and stays well under the 300ms target.
const DefaultHistorySize = 2048

// subscription is one registered consumer of the fan-out.
type subscription struct {
	filter    func(events.Event) bool
	closeOnce sync.Once
}

// Broadcaster fans out events from a single upstream channel to all subscribers.
//
// Every event passing through the single run goroutine receives a monotonic
// Seq and is kept in a bounded history. Subscribers can resume from a cursor
// (SSE Last-Event-ID / ?since=): SubscribeAfter replays the missed history
// atomically with registration, so reconnect catch-up is gap-free and never
// delivers the same sequence twice.
type Broadcaster struct {
	mu      sync.RWMutex
	clients map[chan events.Event]*subscription
	history []events.Event // oldest-first, trimmed to histCap
	histCap int
	nextSeq uint64
	closed  bool
}

// NewBroadcaster starts a broadcaster that reads from upstream and fans out to
// all subscribers. It stops when ctx is cancelled or upstream is closed.
func NewBroadcaster(ctx context.Context, upstream <-chan events.Event) *Broadcaster {
	return NewBroadcasterWithHistory(ctx, upstream, DefaultHistorySize)
}

// NewBroadcasterWithHistory is like NewBroadcaster but lets the caller size
// the replay history (tests use a small cap). A non-positive cap falls back to
// DefaultHistorySize.
func NewBroadcasterWithHistory(ctx context.Context, upstream <-chan events.Event, historyCap int) *Broadcaster {
	if historyCap <= 0 {
		historyCap = DefaultHistorySize
	}
	b := &Broadcaster{
		clients: make(map[chan events.Event]*subscription),
		histCap: historyCap,
	}
	go b.run(ctx, upstream)
	return b
}

// Subscribe registers a new subscriber (no filter — all events pass) and returns
// its dedicated channel (buffered, size 32).
func (b *Broadcaster) Subscribe() chan events.Event {
	return b.SubscribeFunc(nil)
}

// SubscribeFunc registers a new subscriber with an optional filter function.
// Only events for which filter returns true are delivered to the channel.
// A nil filter passes all events. The subscription is live-only (no replay);
// use SubscribeAfter to catch up from a resume cursor.
func (b *Broadcaster) SubscribeFunc(filter func(events.Event) bool) chan events.Event {
	return b.SubscribeAfter(filter, 0)
}

// SubscribeAfter registers a subscriber and first delivers retained events
// with Seq > after that pass filter, in ascending sequence order, followed by
// live events. A zero after means live-only.
//
// Registration, the replay batch and the sequence watermark all happen under
// the write lock that publish uses for fan-out, so no live event can be
// delivered before the replay is queued and no event is duplicated between
// replay and live delivery. The channel buffer is sized to hold the whole
// replay batch plus the normal live buffer.
func (b *Broadcaster) SubscribeAfter(filter func(events.Event) bool, after uint64) chan events.Event {
	b.mu.Lock()
	defer b.mu.Unlock()

	var replay []events.Event
	if after > 0 {
		for _, e := range b.history {
			if e.Seq <= after {
				continue
			}
			if filter != nil && !filter(e) {
				continue
			}
			replay = append(replay, e)
		}
	}

	// Generous live buffer absorbs bursts (e.g. a burst of service operations
	// each emitting several state transitions) while the SSE handler drains
	// and writes to the client. The replay batch is added on top so resume
	// delivery never blocks or overflows.
	ch := make(chan events.Event, 256+len(replay))
	b.clients[ch] = &subscription{filter: filter}
	for _, e := range replay {
		// The buffer capacity above guarantees this send never blocks.
		ch <- e
	}
	return ch
}

// Unsubscribe removes a subscriber and closes its channel exactly once. It is
// safe to call more than once and after Close.
func (b *Broadcaster) Unsubscribe(ch chan events.Event) {
	b.mu.Lock()
	sub, ok := b.clients[ch]
	if ok {
		delete(b.clients, ch)
	}
	b.mu.Unlock()
	if ok {
		sub.closeOnce.Do(func() { close(ch) })
	}
}

// Close unregisters and closes every subscriber channel. The fan-out goroutine
// still exits when its context is cancelled or upstream closes; Close itself
// does not wait for it. Idempotent.
func (b *Broadcaster) Close() {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return
	}
	b.closed = true
	clients := b.clients
	b.clients = make(map[chan events.Event]*subscription)
	b.mu.Unlock()

	for ch, sub := range clients {
		sub.closeOnce.Do(func() { close(ch) })
	}
}

// LatestSeq returns the sequence number of the most recently published event
// (0 before the first event).
func (b *Broadcaster) LatestSeq() uint64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return b.nextSeq
}

// OldestSeq returns the sequence number of the oldest retained event, or 0
// when the history is empty. A resume cursor smaller than OldestSeq-1 cannot
// be fully replayed from the history buffer.
func (b *Broadcaster) OldestSeq() uint64 {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if len(b.history) == 0 {
		return 0
	}
	return b.history[0].Seq
}

// ClientCount returns the number of active subscribers.
func (b *Broadcaster) ClientCount() int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.clients)
}

// publish assigns the next sequence, retains the event in the bounded history
// and fans it out to every matching subscriber. It is the only place events
// enter the fan-out, and only the run goroutine calls it.
func (b *Broadcaster) publish(e events.Event) {
	b.mu.Lock()
	e.Seq = b.nextSeq + 1
	b.nextSeq = e.Seq

	b.history = append(b.history, e)
	if excess := len(b.history) - b.histCap; excess > 0 {
		// Copy the retained tail so the trimmed backing array and the old
		// prefix are released promptly.
		b.history = append(make([]events.Event, 0, b.histCap), b.history[excess:]...)
	}

	for ch, sub := range b.clients {
		if sub.filter != nil && !sub.filter(e) {
			continue
		}
		select {
		case ch <- e:
		default:
			logger.Warn("[sse] client channel full, dropping %s event seq=%d", e.Type, e.Seq)
		}
	}
	b.mu.Unlock()
}

func (b *Broadcaster) run(ctx context.Context, upstream <-chan events.Event) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-upstream:
			if !ok {
				return
			}
			b.publish(e)
		}
	}
}

// newBroadcasterFromBackend wires all enabled sub-backend event channels into
// a single Broadcaster. Called once by Backend.New().
func newBroadcasterFromBackend(ctx context.Context, b *Backend) *Broadcaster {
	var srcs []<-chan events.Event
	if b.Bluetooth != nil {
		srcs = append(srcs, b.Bluetooth.Events())
	}
	if b.Input != nil {
		srcs = append(srcs, b.Input.Events())
	}
	if b.Login1 != nil {
		srcs = append(srcs, b.Login1.Events())
	}
	if b.MPRIS != nil {
		srcs = append(srcs, b.MPRIS.Events())
	}
	if b.Pulse != nil {
		srcs = append(srcs, b.Pulse.Events())
	}
	if b.Systemd != nil {
		srcs = append(srcs, b.Systemd.Events())
	}
	if b.Upgrade != nil {
		srcs = append(srcs, b.Upgrade.Events())
	}
	return NewBroadcaster(ctx, fanIn(ctx, srcs...))
}

// fanIn merges multiple event channels into one.
// Nil sources are skipped. The merged channel is closed when all sources exit
// or ctx is cancelled.
func fanIn(ctx context.Context, sources ...<-chan events.Event) <-chan events.Event {
	merged := make(chan events.Event, 64)
	var wg sync.WaitGroup

	for _, src := range sources {
		if src == nil {
			continue
		}
		wg.Add(1)
		go func(ch <-chan events.Event) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case e, ok := <-ch:
					if !ok {
						return
					}
					select {
					case merged <- e:
					case <-ctx.Done():
						return
					}
				}
			}
		}(src)
	}

	go func() {
		wg.Wait()
		close(merged)
	}()

	return merged
}
