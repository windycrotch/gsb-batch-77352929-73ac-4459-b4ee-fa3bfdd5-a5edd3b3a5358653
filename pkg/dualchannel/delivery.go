package dualchannel

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

// Message is one conversation message as seen by the simulated (or adapted
// real) channel. ID is globally unique within the bridge account and stable
// across reconnects (the remote message ID used for idempotent delivery).
type Message struct {
	ConvID string
	ID     string
	Seq    int64 // per-conversation ordering, monotonic from the channel
	Text   string
}

// DeliverySink is the downstream delivery seam. In production this is the
// bridge's QueueRemoteEvent/Matrix send path, which itself deduplicates by
// remote message ID; the acceptance harness uses a counting sink.
type DeliverySink interface {
	// Deliver hands one message to the downstream. Implementations must be
	// safe for concurrent use and must be idempotent on Message.ID when the
	// bridge ledger says the message is not yet known; the ledger is the
	// primary dedup gate.
	Deliver(ctx context.Context, msg Message) error
}

// CountingSink records every Deliver call and per-ID call counts. It lets the
// acceptance suite assert the duplicate bound (same ID delivered more than
// once).
type CountingSink struct {
	mu      sync.Mutex
	calls   []Message
	counts  map[string]int
	failIDs map[string]int // id -> number of initial failures before success
	delayed time.Duration  // artificial per-delivery latency
}

// NewCountingSink creates a counting sink.
func NewCountingSink() *CountingSink {
	return &CountingSink{counts: make(map[string]int), failIDs: make(map[string]int)}
}

// SetFailureOnce makes Deliver return an error for the first failN calls of
// each listed ID (simulating a lost ack / transient downstream failure).
func (s *CountingSink) SetFailureOnce(ids ...string) {
	s.mu.Lock()
	for _, id := range ids {
		s.failIDs[id] = 1
	}
	s.mu.Unlock()
}

// SetDelay adds an artificial latency to every delivery (used to exercise the
// 5-second redelivery budget with compressed timings).
func (s *CountingSink) SetDelay(d time.Duration) {
	s.mu.Lock()
	s.delayed = d
	s.mu.Unlock()
}

// Deliver implements DeliverySink.
func (s *CountingSink) Deliver(ctx context.Context, msg Message) error {
	s.mu.Lock()
	if s.failIDs[msg.ID] > 0 {
		s.failIDs[msg.ID]--
		s.mu.Unlock()
		return contextDeadlineOrError(ctx, "simulated downstream failure")
	}
	delay := s.delayed
	s.calls = append(s.calls, msg)
	s.counts[msg.ID]++
	s.mu.Unlock()
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func contextDeadlineOrError(ctx context.Context, msg string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return &SinkError{Msg: msg}
}

// SinkError is a synthetic downstream delivery failure.
type SinkError struct{ Msg string }

// Error implements error.
func (e *SinkError) Error() string { return e.Msg }

// Calls returns a copy of all delivered messages in call order.
func (s *CountingSink) Calls() []Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Message, len(s.calls))
	copy(out, s.calls)
	return out
}

// CallCount returns the total number of successful Deliver calls.
func (s *CountingSink) CallCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.calls)
}

// DuplicateCount returns the number of extra deliveries: for each ID with
// count c it contributes c-1 (only counting successful sink calls).
func (s *CountingSink) DuplicateCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	dup := 0
	for _, c := range s.counts {
		if c > 1 {
			dup += c - 1
		}
	}
	return dup
}

// CountFor returns the successful delivery count for one message ID.
func (s *CountingSink) CountFor(id string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.counts[id]
}

// DeliveredIDs returns the set of IDs ever successfully delivered.
func (s *CountingSink) DeliveredIDs() map[string]bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]bool, len(s.counts))
	for id, c := range s.counts {
		if c > 0 {
			out[id] = true
		}
	}
	return out
}

// ProgressStore is the durable processing-progress seam. In production this is
// the bridge database (message rows / delivery markers); the in-memory version
// models the ledger that survives a simulated reconnect within the process.
type ProgressStore interface {
	// Processed reports whether the message has been fully handled.
	Processed(id string) bool
	// MarkProcessed records successful processing.
	MarkProcessed(id string)
	// Unmark removes a processed marker, modeling the crash window where the
	// downstream delivery happened but the progress record was not durable.
	Unmark(id string)
}

// MemoryProgressStore is a concurrency-safe in-memory ProgressStore.
type MemoryProgressStore struct {
	mu        sync.Mutex
	processed map[string]struct{}
}

// NewMemoryProgressStore creates an empty progress store.
func NewMemoryProgressStore() *MemoryProgressStore {
	return &MemoryProgressStore{processed: make(map[string]struct{})}
}

// Processed implements ProgressStore.
func (s *MemoryProgressStore) Processed(id string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.processed[id]
	return ok
}

// MarkProcessed implements ProgressStore.
func (s *MemoryProgressStore) MarkProcessed(id string) {
	s.mu.Lock()
	s.processed[id] = struct{}{}
	s.mu.Unlock()
}

// Unmark implements ProgressStore.
func (s *MemoryProgressStore) Unmark(id string) {
	s.mu.Lock()
	delete(s.processed, id)
	s.mu.Unlock()
}

// RedeliveryMetrics holds the acceptance measurements for one recovery.
type RedeliveryMetrics struct {
	// Replayed is the number of messages in the reconnect replay batch.
	Replayed int
	// Suppressed is the number skipped because the ledger already had them.
	Suppressed int
	// Delivered is the number of successful downstream deliveries in this run.
	Delivered int
	// Failed is the number of delivery attempts that returned an error and
	// remain pending for retry.
	Failed int
	// DuplicateSinkCalls is the number of sink calls for IDs already
	// successfully delivered before this run (the measurable duplicate bound).
	DuplicateSinkCalls int
	// Latency is the time from the first replay ingest to the last successful
	// delivery of the batch (the "补投耗时").
	Latency time.Duration
	// MaxConvLatency is the worst per-conversation completion latency.
	MaxConvLatency time.Duration
}

// RedeliveryCoordinator reconciles a channel's reconnect replay against the
// processing ledger and delivers exactly the not-yet-processed messages in
// per-conversation sequence order. It guarantees:
//
//   - already-processed messages are never handed to the sink again
//     (no duplicate delivery of handled messages);
//   - every unprocessed message is eventually delivered (no loss), with
//     failed deliveries retained for retry;
//   - per-conversation redelivery completes within the caller's deadline.
type RedeliveryCoordinator struct {
	ledger ProgressStore
	sink   DeliverySink

	mu sync.Mutex
	// pending per conversation, ordered by Seq; messages that failed delivery.
	pending map[string][]Message
	// firstReplayAt / convStart track latency.
	firstReplayAt time.Time
	convStart     map[string]time.Time

	// metrics accumulated across runs
	totalDelivered  atomic.Int64
	totalSuppressed atomic.Int64
}

// NewRedeliveryCoordinator creates a coordinator. If ledger is nil an
// in-memory store is used.
func NewRedeliveryCoordinator(ledger ProgressStore, sink DeliverySink) *RedeliveryCoordinator {
	if ledger == nil {
		ledger = NewMemoryProgressStore()
	}
	return &RedeliveryCoordinator{
		ledger:    ledger,
		sink:      sink,
		pending:   make(map[string][]Message),
		convStart: make(map[string]time.Time),
	}
}

// Ledger exposes the progress store (for scenario setup such as Unmark).
func (c *RedeliveryCoordinator) Ledger() ProgressStore { return c.ledger }

// PendingCount returns the number of messages still awaiting delivery.
func (c *RedeliveryCoordinator) PendingCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, q := range c.pending {
		n += len(q)
	}
	return n
}

// Replay ingests a reconnect replay batch (the channel re-pushing history for
// one or more conversations, typically overlapping the last processed
// messages) and delivers every not-yet-processed message in order. It returns
// per-run metrics. Delivery failures stay pending and can be retried with
// RetryPending.
//
// The batch is sorted per conversation by Seq before delivery so ordering is
// preserved even if the simulated channel pushes them out of order.
func (c *RedeliveryCoordinator) Replay(ctx context.Context, batch []Message) RedeliveryMetrics {
	metrics := RedeliveryMetrics{Replayed: len(batch)}
	start := time.Now()
	if c.firstReplayAt.IsZero() {
		c.firstReplayAt = start
	}

	// Group and order by conversation/sequence.
	byConv := make(map[string][]Message)
	for _, m := range batch {
		byConv[m.ConvID] = append(byConv[m.ConvID], m)
	}
	for conv, msgs := range byConv {
		sortMessagesBySeq(msgs)
		c.mu.Lock()
		// Reset the per-conversation latency anchor for this replay so the
		// measured completion time is specific to this redelivery batch.
		c.convStart[conv] = start
		// Merge with any previously pending (failed) messages, deduplicating
		// by ID while keeping sequence order.
		existing := c.pending[conv]
		merged := mergeMessages(existing, msgs)
		c.pending[conv] = merged
		c.mu.Unlock()
	}

	c.deliverPending(ctx, &metrics)
	metrics.Latency = time.Since(start)
	return metrics
}

// RetryPending retries all messages whose previous delivery failed. It returns
// the updated metrics (only retried items are counted as Delivered/Suppressed).
func (c *RedeliveryCoordinator) RetryPending(ctx context.Context) RedeliveryMetrics {
	metrics := RedeliveryMetrics{}
	c.deliverPending(ctx, &metrics)
	return metrics
}

// deliverPending walks every conversation queue in sequence order and delivers
// messages that the ledger does not mark processed. Successfully delivered
// messages are marked and removed; failures remain at the front for retry.
func (c *RedeliveryCoordinator) deliverPending(ctx context.Context, metrics *RedeliveryMetrics) {
	// Snapshot conversation ids so delivery doesn't hold the lock (sink may
	// block on latency/context).
	c.mu.Lock()
	convs := make([]string, 0, len(c.pending))
	for conv, q := range c.pending {
		if len(q) > 0 {
			convs = append(convs, conv)
		}
	}
	c.mu.Unlock()
	sortStrings(convs)

	for _, conv := range convs {
		for {
			c.mu.Lock()
			q := c.pending[conv]
			if len(q) == 0 {
				c.mu.Unlock()
				break
			}
			msg := q[0]
			start := c.convStart[conv]
			c.mu.Unlock()

			if c.ledger.Processed(msg.ID) {
				// Already handled (e.g. marked by an earlier successful delivery
				// or by the real bridge DB): suppress and drop from queue.
				c.dropHead(conv, msg.ID)
				metrics.Suppressed++
				c.totalSuppressed.Add(1)
				continue
			}

			err := c.sink.Deliver(ctx, msg)
			if err != nil {
				metrics.Failed++
				// Keep the message at the head for a later retry; stop this
				// conversation to preserve ordering.
				break
			}
			// Success: record progress BEFORE removing from the queue. In the
			// real bridge this marker is the durable message row.
			c.ledger.MarkProcessed(msg.ID)
			c.dropHead(conv, msg.ID)
			metrics.Delivered++
			c.totalDelivered.Add(1)

			if !start.IsZero() {
				if d := time.Since(start); d > metrics.MaxConvLatency {
					metrics.MaxConvLatency = d
				}
			}
		}
	}
	if !c.firstReplayAt.IsZero() {
		if d := time.Since(c.firstReplayAt); d > metrics.Latency {
			metrics.Latency = d
		}
	}
}

// dropHead removes the head message if its ID matches (it should).
func (c *RedeliveryCoordinator) dropHead(conv, id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	q := c.pending[conv]
	if len(q) > 0 && q[0].ID == id {
		c.pending[conv] = q[1:]
	} else {
		// Remove by ID defensively.
		out := q[:0]
		for _, m := range q {
			if m.ID != id {
				out = append(out, m)
			}
		}
		c.pending[conv] = out
	}
}

// AllDelivered reports whether no pending messages remain.
func (c *RedeliveryCoordinator) AllDelivered() bool { return c.PendingCount() == 0 }

// mergeMessages merges two ordered slices and deduplicates by ID, keeping the
// lowest Seq position.
func mergeMessages(a, b []Message) []Message {
	byID := make(map[string]Message, len(a)+len(b))
	order := make([]string, 0, len(a)+len(b))
	add := func(m Message) {
		if _, ok := byID[m.ID]; !ok {
			order = append(order, m.ID)
		}
		byID[m.ID] = m
	}
	for _, m := range a {
		add(m)
	}
	for _, m := range b {
		add(m)
	}
	out := make([]Message, 0, len(order))
	for _, id := range order {
		out = append(out, byID[id])
	}
	sortMessagesBySeq(out)
	return out
}

// DeadlineExceeded is a convenience for tests: wait until all pending messages
// are delivered or the deadline passes, retrying failed items with a short
// interval. Returns true if everything drained.
func (c *RedeliveryCoordinator) DrainUntil(ctx context.Context, deadline time.Time, retryInterval time.Duration) bool {
	for time.Now().Before(deadline) {
		if c.AllDelivered() {
			return true
		}
		c.RetryPending(ctx)
		if c.AllDelivered() {
			return true
		}
		select {
		case <-time.After(retryInterval):
		case <-ctx.Done():
			return false
		}
	}
	return c.AllDelivered()
}
