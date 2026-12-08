package settlement

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// MemoryOrderStore is the in-process order-side state used by the local sample
// and tests. It implements the same terminal-guarded apply rule as the
// production GORM adapter (order/internal/payment_status_reconciler.go).
type MemoryOrderStore struct {
	mu          sync.Mutex
	status      map[uint64]Status
	transitions map[uint64]int
	applyCalls  int64
}

// NewMemoryOrderStore creates an empty order store.
func NewMemoryOrderStore() *MemoryOrderStore {
	return &MemoryOrderStore{
		status:      make(map[uint64]Status),
		transitions: make(map[uint64]int),
	}
}

// PutOrder creates an order row with the given initial status (use StatusPending
// for a freshly placed order). It is the test/sample analogue of order creation.
func (s *MemoryOrderStore) PutOrder(orderID uint64, initial Status) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.status[orderID]; !exists {
		if initial == "" {
			initial = StatusPending
		}
		s.status[orderID] = initial
	}
}

// ApplyStatus implements OrderStatusApplier with the hard terminal guard.
func (s *MemoryOrderStore) ApplyStatus(_ context.Context, orderID uint64, in Status) (ApplyResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.applyCalls++

	current, visible := s.status[orderID]
	if !visible {
		return ApplyResult{Outcome: ApplyNotFound}, nil
	}
	if current == "" {
		current = StatusPending
	}

	if current.Terminal() {
		if current == in {
			return ApplyResult{Outcome: ApplyAlreadyCurrent, Current: current}, nil
		}
		// Hard boundary A3/A8: a terminal order never moves, even when a
		// conflicting terminal callback arrives later.
		return ApplyResult{Outcome: ApplyTerminalLocked, Current: current}, nil
	}

	if !in.Terminal() {
		if current == in {
			return ApplyResult{Outcome: ApplyAlreadyCurrent, Current: current}, nil
		}
		// Non-terminal request (e.g. a pending ping) does not advance the order.
		return ApplyResult{Outcome: ApplyIgnored, Current: current}, nil
	}

	s.status[orderID] = in
	s.transitions[orderID]++
	return ApplyResult{Outcome: ApplyApplied, Current: in, Changed: true}, nil
}

// StatusOf returns the canonical current status of an order.
func (s *MemoryOrderStore) StatusOf(orderID uint64) (Status, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, ok := s.status[orderID]
	return st, ok
}

// TransitionCount returns how many real non-terminal->terminal transitions an
// order experienced (must be at most 1).
func (s *MemoryOrderStore) TransitionCount(orderID uint64) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.transitions[orderID]
}

// TotalTransitions returns the number of effective status transitions across
// all orders (the "no duplicate 落账" counter on the order side).
func (s *MemoryOrderStore) TotalTransitions() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	total := 0
	for _, n := range s.transitions {
		total += n
	}
	return total
}

// ApplyCalls returns the total number of guarded apply calls received.
func (s *MemoryOrderStore) ApplyCalls() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.applyCalls
}

// MemoryOrderPusher adapts an OrderStatusApplier to the OrderPusher port used
// by the dispatcher. Duplicate and terminal-locked outcomes are acknowledged
// (nil) because they are already converged; only not-found and real errors
// drive retry/park behaviour.
type MemoryOrderPusher struct {
	Applier OrderStatusApplier
}

// NewMemoryOrderPusher wraps an applier as an OrderPusher.
func NewMemoryOrderPusher(applier OrderStatusApplier) *MemoryOrderPusher {
	return &MemoryOrderPusher{Applier: applier}
}

// PushOrderStatus implements OrderPusher.
func (p *MemoryOrderPusher) PushOrderStatus(ctx context.Context, cb Callback) error {
	if p.Applier == nil {
		return fmt.Errorf("%w: no order applier configured", ErrDownstreamUnavailable)
	}
	res, err := p.Applier.ApplyStatus(ctx, cb.OrderID, cb.Status)
	if err != nil {
		return err
	}
	switch res.Outcome {
	case ApplyNotFound:
		return fmt.Errorf("%w: order_id=%d", ErrOrderNotFound, cb.OrderID)
	case ApplyTerminalLocked, ApplyAlreadyCurrent, ApplyApplied, ApplyIgnored:
		return nil
	default:
		return fmt.Errorf("settlement: unexpected apply outcome %q", res.Outcome)
	}
}

// FlakyOrderPusher simulates a downstream order service that is briefly
// unreachable. While Down is true every push fails with
// ErrDownstreamUnavailable; after Recover the optional inner pusher handles
// the call (or the push is acknowledged when Inner is nil).
type FlakyOrderPusher struct {
	mu      sync.Mutex
	down    bool
	calls   int64
	latency time.Duration
	inner   OrderPusher
}

// NewFlakyOrderPusher wraps inner (may be nil) with a controllable outage.
func NewFlakyOrderPusher(inner OrderPusher) *FlakyOrderPusher {
	return &FlakyOrderPusher{inner: inner}
}

// SetDown toggles the simulated outage.
func (f *FlakyOrderPusher) SetDown(down bool) {
	f.mu.Lock()
	f.down = down
	f.mu.Unlock()
}

// Recover ends the outage.
func (f *FlakyOrderPusher) Recover() { f.SetDown(false) }

// IsDown reports the current outage flag.
func (f *FlakyOrderPusher) IsDown() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.down
}

// Calls returns the number of PushOrderStatus attempts.
func (f *FlakyOrderPusher) Calls() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// SetLatency adds an artificial per-call delay (used to shape timing tests).
func (f *FlakyOrderPusher) SetLatency(d time.Duration) {
	f.mu.Lock()
	f.latency = d
	f.mu.Unlock()
}

// PushOrderStatus implements OrderPusher.
func (f *FlakyOrderPusher) PushOrderStatus(ctx context.Context, cb Callback) error {
	f.mu.Lock()
	f.calls++
	down := f.down
	latency := f.latency
	inner := f.inner
	f.mu.Unlock()

	if latency > 0 {
		select {
		case <-time.After(latency):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if down {
		return fmt.Errorf("%w: simulated order-service outage", ErrDownstreamUnavailable)
	}
	if inner != nil {
		return inner.PushOrderStatus(ctx, cb)
	}
	return nil
}
