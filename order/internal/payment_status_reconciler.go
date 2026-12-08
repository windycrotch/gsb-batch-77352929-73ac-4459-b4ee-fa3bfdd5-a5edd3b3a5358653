package internal

import (
	"context"
	"errors"
	"fmt"

	"github.com/rasadov/EcommerceAPI/order/models"
	"github.com/rasadov/EcommerceAPI/settlement"
	"gorm.io/gorm"
)

// PaymentStatusReconciler is the order-side convergence component. Every
// payment status update arriving through the gRPC UpdateOrderStatus entry
// passes through it. It applies the hard terminal-state guard with a
// compare-and-set so that:
//
//   - duplicate deliveries are idempotent (same status -> already_current);
//   - a terminal order (Success/Failed, including legacy "paid"/aliases) can
//     never be moved back to Pending or to the opposite terminal state;
//   - an update for an order that does not exist yet returns ApplyNotFound,
//     which the payment side uses to park the callback for wait-and-attach.
//
// The same rule is implemented in-process by settlement.MemoryOrderStore so
// the local sample and tests exercise identical semantics without Postgres.
type PaymentStatusReconciler struct {
	store settlement.OrderStatusApplier
}

// NewPaymentStatusReconciler wraps an order status applier (the GORM adapter
// in production, the memory store in the local sample).
func NewPaymentStatusReconciler(store settlement.OrderStatusApplier) *PaymentStatusReconciler {
	return &PaymentStatusReconciler{store: store}
}

// ApplyStatus normalises the raw provider/stored status and applies the
// guarded transition.
func (r *PaymentStatusReconciler) ApplyStatus(ctx context.Context, orderID uint64, rawStatus string) (settlement.ApplyResult, error) {
	if r.store == nil {
		return settlement.ApplyResult{}, fmt.Errorf("payment status reconciler has no store")
	}
	canonical, ok := settlement.NormalizeStatus(rawStatus)
	if !ok {
		// Do not silently coerce an unknown status: returning an error makes
		// the payment outbox retry and surfaces the gap instead of masking it.
		return settlement.ApplyResult{}, fmt.Errorf("unrecognised order payment status %q for order %d", rawStatus, orderID)
	}
	return r.store.ApplyStatus(ctx, orderID, canonical)
}

// GormOrderStatusStore is the production settlement.OrderStatusApplier backed
// by the orders table. The terminal guard is expressed as a conditional UPDATE
// (compare-and-set) so the decision is atomic even under concurrent gRPC
// deliveries; the row is then re-read only to classify a zero-row result.
type GormOrderStatusStore struct {
	db *gorm.DB
}

// NewGormOrderStatusStore creates the GORM-backed guarded status store.
func NewGormOrderStatusStore(db *gorm.DB) *GormOrderStatusStore {
	return &GormOrderStatusStore{db: db}
}

// nonTerminalStatuses are the legacy/empty spellings that still permit a
// transition to a terminal payment status.
var nonTerminalStatuses = []string{
	"pending", "unpaid", "created", "new", "processing",
	"in_progress", "initiated", "awaiting_payment",
}

// ApplyStatus implements settlement.OrderStatusApplier.
func (s *GormOrderStatusStore) ApplyStatus(ctx context.Context, orderID uint64, in settlement.Status) (settlement.ApplyResult, error) {
	if !in.Terminal() {
		current, err := s.currentStatus(ctx, orderID)
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return settlement.ApplyResult{Outcome: settlement.ApplyNotFound}, nil
		}
		if err != nil {
			return settlement.ApplyResult{}, err
		}
		cur, ok := settlement.NormalizeStatus(current)
		if !ok {
			cur = settlement.StatusPending
		}
		if cur == in {
			return settlement.ApplyResult{Outcome: settlement.ApplyAlreadyCurrent, Current: cur}, nil
		}
		return settlement.ApplyResult{Outcome: settlement.ApplyIgnored, Current: cur}, nil
	}

	// Atomic guarded transition: only rows still in a non-terminal state are
	// updated. Works on both PostgreSQL and SQLite (TRIM/LOWER/IN).
	res := s.db.WithContext(ctx).Model(&models.Order{}).
		Where(
			"id = ? AND (payment_status IS NULL OR TRIM(payment_status) = '' OR LOWER(TRIM(payment_status)) IN ?)",
			orderID, nonTerminalStatuses,
		).
		Update("payment_status", string(in))
	if res.Error != nil {
		return settlement.ApplyResult{}, res.Error
	}
	if res.RowsAffected == 1 {
		return settlement.ApplyResult{Outcome: settlement.ApplyApplied, Current: in, Changed: true}, nil
	}

	// Zero rows: the order is missing or already carries a terminal/other
	// status. Re-read and classify with the same state machine as the memory
	// implementation.
	current, err := s.currentStatus(ctx, orderID)
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return settlement.ApplyResult{Outcome: settlement.ApplyNotFound}, nil
	}
	if err != nil {
		return settlement.ApplyResult{}, err
	}

	cur, ok := settlement.NormalizeStatus(current)
	if !ok {
		return settlement.ApplyResult{}, fmt.Errorf(
			"order %d has unrecognised terminal/non-terminal payment_status %q; refusing to overwrite", orderID, current)
	}
	switch {
	case cur == in:
		return settlement.ApplyResult{Outcome: settlement.ApplyAlreadyCurrent, Current: cur}, nil
	case cur.Terminal():
		// Hard boundary: terminal state wins over any later callback.
		return settlement.ApplyResult{Outcome: settlement.ApplyTerminalLocked, Current: cur}, nil
	default:
		// A non-terminal spelling not covered by the guard list (or a race
		// with a concurrent writer). Re-attempt once through the guarded
		// update; if it still misses, report rather than blindly overwrite.
		retry := s.db.WithContext(ctx).Model(&models.Order{}).
			Where("id = ? AND payment_status NOT IN ?", orderID, terminalRawValues()).
			Update("payment_status", string(in))
		if retry.Error != nil {
			return settlement.ApplyResult{}, retry.Error
		}
		if retry.RowsAffected == 1 {
			return settlement.ApplyResult{Outcome: settlement.ApplyApplied, Current: in, Changed: true}, nil
		}
		return settlement.ApplyResult{Outcome: settlement.ApplyTerminalLocked, Current: cur}, nil
	}
}

// currentStatus reads only the payment_status column for an order.
func (s *GormOrderStatusStore) currentStatus(ctx context.Context, orderID uint64) (string, error) {
	var order models.Order
	err := s.db.WithContext(ctx).Select("payment_status").First(&order, orderID).Error
	if err != nil {
		return "", err
	}
	return order.PaymentStatus, nil
}

// terminalRawValues returns every raw spelling classified as terminal, used
// by the defensive second-chance guard.
func terminalRawValues() []string {
	return []string{
		"Success", "success", "Succeeded", "succeeded", "paid", "Paid",
		"Failed", "failed", "Failure", "failure", "Canceled", "canceled",
		"Cancelled", "cancelled", "Declined", "declined", "Rejected", "rejected",
	}
}
