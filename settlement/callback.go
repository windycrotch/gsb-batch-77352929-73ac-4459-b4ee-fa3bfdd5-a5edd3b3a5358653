package settlement

import (
	"context"
	"time"
)

// Callback is one parsed payment-provider notification. It is the unit of
// idempotency, accounting and delivery.
type Callback struct {
	// Key is the stable idempotency identity of the payment notification
	// (typically "pay:<payment_id>"). All repeated deliveries of the same
	// payment must share it.
	Key string
	// OrderID is the order the payment belongs to (metadata.order_id).
	OrderID uint64
	// PaymentID is the provider payment identifier, kept for the local
	// transaction record.
	PaymentID string
	// UserID / CustomerID / amounts / currency are carried through so the
	// payment-side record adapter can persist a complete transaction row.
	UserID       uint64
	CustomerID   string
	TotalPrice   int64
	SettledPrice int64
	Currency     string
	// Status is the canonical terminal/non-terminal result.
	Status Status
	// RawStatus is the original status string from the provider payload.
	RawStatus string
	// EventType is the provider event type (e.g. payment.succeeded).
	EventType string
	// ReceivedAt is when the callback entered the process. Zero means the
	// ingress stamps time.Now at handling.
	ReceivedAt time.Time
}

// Valid reports whether the callback carries the minimum identity needed to
// converge.
func (c Callback) Valid() bool {
	return c.Key != "" && c.OrderID != 0 && c.Status != UnknownStatus
}

// Ack is the stable result returned to the caller (and therefore to the
// payment platform) for every delivery of a callback key. Repeated deliveries
// receive an Ack equal to the first effective one apart from Duplicate.
type Ack struct {
	Key        string
	OrderID    uint64
	Status     Status
	Effective  bool // true only for the single first effective delivery
	Duplicate  bool // true when this delivery was coalesced with an existing key
	Conflict   bool // true when a repeated delivery carried a different status
	RecordedAt time.Time
}

// OrderStatusApplier is the order-side port: apply a canonical status with
// the terminal-state guard. Implementations must be safe for concurrent use.
type OrderStatusApplier interface {
	ApplyStatus(ctx context.Context, orderID uint64, status Status) (ApplyResult, error)
}

// ApplyOutcome classifies an order-side guarded apply.
type ApplyOutcome string

const (
	// ApplyApplied means a non-terminal order transitioned to the requested
	// terminal status (or, for a pending request, was accepted).
	ApplyApplied ApplyOutcome = "applied"
	// ApplyAlreadyCurrent means the stored status already equals the request.
	ApplyAlreadyCurrent ApplyOutcome = "already_current"
	// ApplyTerminalLocked means the order is already terminal and the request
	// would change it; the existing terminal state was preserved.
	ApplyTerminalLocked ApplyOutcome = "terminal_locked"
	// ApplyNotFound means no order row exists for the id.
	ApplyNotFound ApplyOutcome = "not_found"
	// ApplyIgnored means the request carried a non-terminal status that does
	// not advance an order.
	ApplyIgnored ApplyOutcome = "ignored"
)

// ApplyResult is the outcome of an OrderStatusApplier.ApplyStatus call.
type ApplyResult struct {
	Outcome ApplyOutcome
	Current Status
	Changed bool
}

// OrderPusher is the payment-side port that delivers a notification to the
// order service (a gRPC adapter in production, an in-process applier in the
// local sample). Return an error wrapping ErrOrderNotFound when the order is
// not visible yet and ErrDownstreamUnavailable for transient outages.
type OrderPusher interface {
	PushOrderStatus(ctx context.Context, cb Callback) error
}
