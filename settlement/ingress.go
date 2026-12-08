package settlement

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// Ingress is the facade that wires the dedup ledger, effective record store,
// outbox, bounded pending registry and delivery dispatcher into one
// callback-processing entry point.
//
// Typical use:
//
//	ing := settlement.NewIngress(settlement.NewMemoryRecordStore(), pusher, opts...)
//	defer ing.Close()
//	ack, err := ing.Handle(ctx, cb)   // fast, idempotent, budget-bounded
//	...
//	ing.WaitSettled(ctx, 30*time.Second)
type Ingress struct {
	cfg     Config
	records RecordStore
	outbox  OutboxStore
	pending *PendingRegistry
	ledger  *DedupLedger
	metrics *Metrics
	latency *Histogram
	disp    *Dispatcher

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
	closed atomic.Bool
}

// NewIngress builds and starts an Ingress. The dispatcher goroutine runs until
// Close is called. A nil records store defaults to the memory store; a nil
// pusher means deliveries are acknowledged without touching an order (useful
// for ledger-only tests).
func NewIngress(records RecordStore, pusher OrderPusher, opts ...Option) *Ingress {
	cfg := DefaultConfig()
	for _, opt := range opts {
		opt(&cfg)
	}
	if records == nil {
		records = NewMemoryRecordStore()
	}
	outbox := NewMemoryOutbox()
	pending := NewPendingRegistry(cfg.Pending)
	metrics := &Metrics{}
	latency := NewHistogram()
	disp := newDispatcher(cfg, outbox, pending, pusher, metrics)

	ctx, cancel := context.WithCancel(context.Background())
	ing := &Ingress{
		cfg:     cfg,
		records: records,
		outbox:  outbox,
		pending: pending,
		ledger:  NewDedupLedger(),
		metrics: metrics,
		latency: latency,
		disp:    disp,
		ctx:     ctx,
		cancel:  cancel,
	}
	ing.wg.Add(1)
	go func() {
		defer ing.wg.Done()
		disp.run(ctx)
	}()
	return ing
}

// Handle processes one callback through the idempotent convergence pipeline.
//
// The critical path is intentionally short: one ledger acquisition, one
// insert-if-absent record write and one in-memory outbox enqueue. All order
// delivery happens asynchronously on the dispatcher, which is what keeps the
// P95/P99 callback interface latency inside budget under 200-way concurrency.
func (g *Ingress) Handle(ctx context.Context, cb Callback) (Ack, error) {
	start := time.Now()
	defer func() { g.latency.Observe(time.Since(start)) }()

	if !cb.Valid() {
		return Ack{}, fmt.Errorf("%w: key=%q order_id=%d status=%q",
			ErrInvalidCallback, cb.Key, cb.OrderID, cb.Status)
	}
	if cb.ReceivedAt.IsZero() {
		cb.ReceivedAt = time.Now().UTC()
	}
	g.metrics.received.Add(1)

	res := g.ledger.Acquire(cb.Key)
	if !res.Acquired {
		if res.Slot.Committed() {
			return g.duplicateAck(res.Ack, cb), nil
		}
		ack, err := res.Slot.Wait()
		if err != nil {
			return Ack{}, err
		}
		return g.duplicateAck(ack, cb), nil
	}

	// Winning delivery: write the single effective transaction record.
	rec := &Record{
		Key:          cb.Key,
		OrderID:      cb.OrderID,
		PaymentID:    cb.PaymentID,
		UserID:       cb.UserID,
		CustomerID:   cb.CustomerID,
		TotalPrice:   cb.TotalPrice,
		SettledPrice: cb.SettledPrice,
		Currency:     cb.Currency,
		Status:       cb.Status,
		RawStatus:    cb.RawStatus,
		EventType:    cb.EventType,
		CreatedAt:    cb.ReceivedAt,
	}
	created, err := g.records.PutEffective(ctx, rec)
	if err != nil {
		g.ledger.Abort(cb.Key, err)
		return Ack{}, fmt.Errorf("persist effective transaction record: %w", err)
	}
	g.metrics.recordWrites.Add(1)

	firstStatus := cb.Status
	if !created {
		// The record already existed (e.g. store shared across restarts):
		// adopt its immutable first result instead of writing again.
		if existing, getErr := g.records.Get(ctx, cb.Key); getErr == nil && existing != nil {
			firstStatus = existing.Status
		}
	}

	if err := g.outbox.Add(ctx, &Message{
		Key:        cb.Key,
		Callback:   cb,
		State:      MsgPending,
		EnqueuedAt: cb.ReceivedAt,
	}); err != nil {
		g.ledger.Abort(cb.Key, err)
		return Ack{}, fmt.Errorf("enqueue order notification: %w", err)
	}
	g.metrics.outboxEnqueued.Add(1)
	g.metrics.effective.Add(1)

	ack := Ack{
		Key:        cb.Key,
		OrderID:    cb.OrderID,
		Status:     firstStatus,
		Effective:  true,
		Duplicate:  false,
		RecordedAt: time.Now().UTC(),
	}
	g.ledger.Commit(cb.Key, ack, false)
	g.disp.Wake()
	return ack, nil
}

// duplicateAck builds the stable response for a repeated delivery. The status
// always equals the first effective result; a conflicting payload is flagged
// but never changes the settled state.
func (g *Ingress) duplicateAck(first Ack, cb Callback) Ack {
	g.metrics.duplicates.Add(1)
	ack := first
	ack.Effective = false
	ack.Duplicate = true
	if ack.Status != cb.Status {
		ack.Conflict = true
		g.metrics.conflicts.Add(1)
	}
	return ack
}

// WaitSettled blocks until every outbox message is Delivered or Dead, or the
// timeout/context expires. It is the test/sample hook for the recovery SLA.
func (g *Ingress) WaitSettled(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for {
		st := g.outbox.Stats(ctx)
		if st.Active() == 0 {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("settlement: backlog not settled within %s: stats=%+v", timeout, st)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// WaitPendingDrained waits until the pending registry is empty (all parked
// entries attached/removed or expired).
func (g *Ingress) WaitPendingDrained(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(2 * time.Millisecond)
	defer ticker.Stop()
	for g.pending.Len() > 0 {
		if !time.Now().Before(deadline) {
			return fmt.Errorf("settlement: %d pending entries remain after %s", g.pending.Len(), timeout)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
	return nil
}

// Close stops the dispatcher and waits for its loop to exit. It is safe to
// call multiple times.
func (g *Ingress) Close() error {
	if !g.closed.CompareAndSwap(false, true) {
		return nil
	}
	g.cancel()
	done := make(chan struct{})
	go func() {
		g.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-time.After(3 * time.Second):
		return fmt.Errorf("settlement: dispatcher did not stop within 3s")
	}
}

// Metrics returns a snapshot of convergence counters.
func (g *Ingress) Metrics() MetricsSnapshot { return g.metrics.snapshot() }

// Latency returns the callback-handle latency histogram.
func (g *Ingress) Latency() *Histogram { return g.latency }

// Pending exposes the bounded pending registry (cap/TTL inspection).
func (g *Ingress) Pending() *PendingRegistry { return g.pending }

// Outbox exposes the outbox store (inspection).
func (g *Ingress) Outbox() OutboxStore { return g.outbox }

// Records exposes the effective record store.
func (g *Ingress) Records() RecordStore { return g.records }

// Wake nudges the dispatcher (used by tests after external state changes).
func (g *Ingress) Wake() { g.disp.Wake() }
