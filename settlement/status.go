// Package settlement implements the transport-agnostic convergence kernel for
// payment callbacks driving order payment status.
//
// It is deliberately built on the Go standard library only so that the same
// kernel runs in unit tests, the repeatable local sample
// (cmd/callbackdemo) and the real payment/order services.
//
// The kernel provides four guarantees that together close the loop from a
// payment initiation to a terminal order state:
//
//   - Exactly-once effective accounting: every callback identity is applied
//     to the local transaction ledger at most once. Concurrent deliveries of
//     the same identity are coalesced; duplicates receive the first result.
//   - Bounded wait-and-attach: a callback that arrives before the order is
//     visible is parked in a capped, TTL-expiring pending registry and is
//     retried until the order becomes visible. Entries can never accumulate
//     without bound.
//   - Terminal-state immutability: once an order reaches Success/Failed the
//     guarded compare-and-set rejects every later transition (including a
//     conflicting terminal callback).
//   - Recoverable delivery: every effective callback is enqueued in an
//     outbox and delivered by a retry dispatcher with exponential backoff.
//     Brief downstream outages leave a backlog that drains automatically
//     after recovery; receiver-side guarded updates make redelivery safe.
package settlement

import (
	"errors"
	"fmt"
	"strings"
)

// Status is the canonical payment/order status used by the convergence kernel.
type Status string

const (
	// StatusPending is the non-terminal state of a newly created order.
	// It also represents empty / legacy raw values.
	StatusPending Status = "Pending"
	// StatusSuccess is the successful terminal state ("paid"/"Success").
	StatusSuccess Status = "Success"
	// StatusFailed is the failed terminal state ("Failed"/"cancelled").
	StatusFailed Status = "Failed"
)

// UnknownStatus is returned by NormalizeStatus for values the kernel cannot
// classify. It is never persisted as an order state.
const UnknownStatus Status = ""

// Terminal reports whether s is a final state that must never be overwritten.
func (s Status) Terminal() bool {
	return s == StatusSuccess || s == StatusFailed
}

var successAliases = map[string]Status{
	"success":           StatusSuccess,
	"succeeded":         StatusSuccess,
	"successful":        StatusSuccess,
	"payment.succeeded": StatusSuccess,
	"payment_success":   StatusSuccess,
	"payment-succeeded": StatusSuccess,
	"paid":              StatusSuccess,
	"captured":          StatusSuccess,
	"completed":         StatusSuccess,
	"complete":          StatusSuccess,
}

var failedAliases = map[string]Status{
	"failed":           StatusFailed,
	"failure":          StatusFailed,
	"fail":             StatusFailed,
	"payment.failed":   StatusFailed,
	"payment_failed":   StatusFailed,
	"payment-failed":   StatusFailed,
	"canceled":         StatusFailed,
	"cancelled":        StatusFailed,
	"canceled_payment": StatusFailed,
	"declined":         StatusFailed,
	"rejected":         StatusFailed,
	"error":            StatusFailed,
}

var pendingAliases = map[string]Status{
	"":                 StatusPending,
	"pending":          StatusPending,
	"awaiting_payment": StatusPending,
	"awaiting payment": StatusPending,
	"unpaid":           StatusPending,
	"created":          StatusPending,
	"new":              StatusPending,
	"processing":       StatusPending,
	"in_progress":      StatusPending,
	"initiated":        StatusPending,
}

// NormalizeStatus maps the heterogeneous status strings produced by payment
// providers and legacy rows onto the canonical Status. The boolean reports
// whether the raw value was recognised. Empty strings normalise to Pending
// because an order row with no payment_status is still awaiting payment.
func NormalizeStatus(raw string) (Status, bool) {
	key := strings.ToLower(strings.TrimSpace(raw))
	if s, ok := successAliases[key]; ok {
		return s, true
	}
	if s, ok := failedAliases[key]; ok {
		return s, true
	}
	if s, ok := pendingAliases[key]; ok {
		return s, true
	}
	return UnknownStatus, false
}

// Sentinel errors used to classify delivery failures. Adapters wrap them with
// fmt.Errorf("...: %w", ...) so errors.Is works across the gRPC boundary.
var (
	// ErrOrderNotFound means the target order row is not visible yet; the
	// notification must be parked for wait-and-attach rather than dropped.
	ErrOrderNotFound = errors.New("settlement: order not visible yet")
	// ErrDownstreamUnavailable means the order service / network is temporarily
	// unreachable; the outbox must retry with backoff.
	ErrDownstreamUnavailable = errors.New("settlement: downstream order service unavailable")
	// ErrInvalidCallback means a callback failed validation (empty key/order).
	ErrInvalidCallback = errors.New("settlement: invalid callback")
)

// NotFoundError is a typed convenience for adapters that want structured
// detail while still satisfying errors.Is(err, ErrOrderNotFound).
type NotFoundError struct {
	OrderID uint64
}

func (e *NotFoundError) Error() string {
	return fmt.Sprintf("settlement: order %d not visible yet", e.OrderID)
}

// Is makes *NotFoundError match the ErrOrderNotFound sentinel.
func (e *NotFoundError) Is(target error) bool {
	return target == ErrOrderNotFound
}
