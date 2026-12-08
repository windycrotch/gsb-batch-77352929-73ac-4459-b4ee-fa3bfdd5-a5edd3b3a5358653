package internal

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/rasadov/EcommerceAPI/order/models"
	"github.com/rasadov/EcommerceAPI/settlement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// reconcilerPusher adapts the order-side PaymentStatusReconciler to the
// settlement.OrderPusher port so the recovery scenario can drive the SAME
// guarded apply component the gRPC UpdateOrderStatus handler uses.
type reconcilerPusher struct {
	r *PaymentStatusReconciler
}

func (p reconcilerPusher) PushOrderStatus(ctx context.Context, cb settlement.Callback) error {
	res, err := p.r.ApplyStatus(ctx, cb.OrderID, string(cb.Status))
	if err != nil {
		return err
	}
	if res.Outcome == settlement.ApplyNotFound {
		return fmt.Errorf("%w: order_id=%d", settlement.ErrOrderNotFound, cb.OrderID)
	}
	return nil
}

// TestPaymentCallback is the order-side half of probe 1
// (`go test ./payment/... ./order/... -run TestPaymentCallback -count=5`).
// It verifies the terminal guard and idempotent apply semantics directly
// against both the in-memory store and the real GORM/SQLite adapter.
func TestPaymentCallback(t *testing.T) {
	ctx := context.Background()

	t.Run("memory reconciler: apply, duplicate, terminal lock and not-found", func(t *testing.T) {
		store := settlement.NewMemoryOrderStore()
		r := NewPaymentStatusReconciler(store)
		const orderID = uint64(6001)
		store.PutOrder(orderID, settlement.StatusPending)

		res, err := r.ApplyStatus(ctx, orderID, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyApplied, res.Outcome)
		assert.True(t, res.Changed)

		// Duplicate same status is an idempotent ack, no second transition.
		res, err = r.ApplyStatus(ctx, orderID, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyAlreadyCurrent, res.Outcome)
		assert.False(t, res.Changed)

		// Out-of-order conflicting terminal callback after Success: locked.
		res, err = r.ApplyStatus(ctx, orderID, "Failed")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyTerminalLocked, res.Outcome)
		assert.Equal(t, settlement.StatusSuccess, res.Current)

		st, _ := store.StatusOf(orderID)
		assert.Equal(t, settlement.StatusSuccess, st, "terminal state must not regress")
		assert.Equal(t, 1, store.TransitionCount(orderID))

		// Legacy alias "paid" is recognised as Success and does not move it.
		res, err = r.ApplyStatus(ctx, orderID, "paid")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyAlreadyCurrent, res.Outcome)

		// Missing order surfaces NotFound for wait-and-attach.
		res, err = r.ApplyStatus(ctx, 999999, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyNotFound, res.Outcome)

		// Unknown status is an error, never a silent overwrite.
		_, err = r.ApplyStatus(ctx, orderID, "weird-status")
		assert.Error(t, err)
	})

	t.Run("gorm sqlite adapter: atomic guarded CAS across repeated and conflicting updates", func(t *testing.T) {
		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		require.NoError(t, db.AutoMigrate(&models.Order{}))

		order := &models.Order{AccountID: 1, TotalPrice: 19.99, PaymentStatus: ""}
		require.NoError(t, db.Create(order).Error)
		orderID := uint64(order.ID)

		store := NewGormOrderStatusStore(db)
		r := NewPaymentStatusReconciler(store)

		// First success moves the empty payment_status to Success.
		res, err := r.ApplyStatus(ctx, orderID, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyApplied, res.Outcome)

		var saved models.Order
		require.NoError(t, db.First(&saved, orderID).Error)
		assert.Equal(t, "Success", saved.PaymentStatus)

		// Duplicate success: already current, row untouched.
		res, err = r.ApplyStatus(ctx, orderID, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyAlreadyCurrent, res.Outcome)

		// Conflicting failed callback must be rejected by the SQL guard and
		// the re-read classification; DB stays Success (A3 on the real adapter).
		res, err = r.ApplyStatus(ctx, orderID, "Failed")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyTerminalLocked, res.Outcome)
		assert.Equal(t, settlement.StatusSuccess, res.Current)

		require.NoError(t, db.First(&saved, orderID).Error)
		assert.Equal(t, "Success", saved.PaymentStatus)

		// A pending legacy value is still transitionable (order visible but
		// unpaid).
		pending := &models.Order{AccountID: 2, TotalPrice: 5, PaymentStatus: "pending"}
		require.NoError(t, db.Create(pending).Error)
		res, err = r.ApplyStatus(ctx, uint64(pending.ID), "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyApplied, res.Outcome)

		// Missing order -> NotFound (drives payment-side wait-and-attach).
		res, err = r.ApplyStatus(ctx, 424242, "Success")
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyNotFound, res.Outcome)
	})
}

// TestDownstreamRecovery is probe 4:
//
//	go test ./order/... -run TestDownstreamRecovery -count=3
//
// The order service (represented by the real PaymentStatusReconciler + guarded
// store behind a flaky transport) is unreachable while a backlog of callbacks
// accumulates (plus ~30% duplicate deliveries). After recovery the outbox
// must drain the entire backlog within the 30s SLA with exactly-once order
// transitions and no duplicate records.
func TestDownstreamRecovery(t *testing.T) {
	ctx := context.Background()

	const backlog = 120
	const duplicates = 36 // 30% of backlog

	orders := settlement.NewMemoryOrderStore()
	for i := 0; i < backlog; i++ {
		orders.PutOrder(uint64(90000+i), settlement.StatusPending)
	}
	reconciler := NewPaymentStatusReconciler(orders)

	// Transport boundary that simulates the whole order service being down.
	flaky := settlement.NewFlakyOrderPusher(reconcilerPusher{r: reconciler})
	flaky.SetDown(true)

	records := settlement.NewMemoryRecordStore()
	ing := settlement.NewIngress(records, flaky,
		settlement.WithDispatcherTiming(5*time.Millisecond, 2*time.Millisecond, 25*time.Millisecond, 5*time.Millisecond))
	t.Cleanup(func() { _ = ing.Close() })

	// Phase 1: callbacks arrive during the outage. Distinct payments first.
	for i := 0; i < backlog; i++ {
		cb := settlement.Callback{
			Key:       fmt.Sprintf("rec-pay-%03d", i),
			OrderID:   uint64(90000 + i),
			PaymentID: fmt.Sprintf("rec-pay-%03d", i),
			Status:    settlement.StatusSuccess,
		}
		ack, err := ing.Handle(ctx, cb)
		require.NoError(t, err)
		assert.True(t, ack.Effective)
	}

	// ~30% duplicate deliveries during the outage: coalesced at the ledger,
	// so they neither add records nor outbox messages.
	for i := 0; i < duplicates; i++ {
		idx := i % backlog
		cb := settlement.Callback{
			Key:       fmt.Sprintf("rec-pay-%03d", idx),
			OrderID:   uint64(90000 + idx),
			PaymentID: fmt.Sprintf("rec-pay-%03d", idx),
			Status:    settlement.StatusSuccess,
		}
		ack, err := ing.Handle(ctx, cb)
		require.NoError(t, err)
		assert.True(t, ack.Duplicate)
		assert.Equal(t, settlement.StatusSuccess, ack.Status)
	}

	// Let the dispatcher attempt the backlog against the down endpoint so the
	// retry/backoff path and delivery-call counters are exercised.
	time.Sleep(400 * time.Millisecond)
	attemptsDuringOutage := flaky.Calls()
	assert.Greater(t, attemptsDuringOutage, int64(backlog),
		"backlog should have been retried while the endpoint was down (calls=%d)", attemptsDuringOutage)
	st := ing.Outbox().Stats(ctx)
	assert.Equal(t, 0, st.Delivered, "nothing should be delivered while the service is down")
	assert.GreaterOrEqual(t, st.Retry+st.Pending+st.WaitingAttach, backlog)

	// Phase 2: order service recovers. The 30s drain SLA starts here.
	recoverAt := time.Now()
	flaky.Recover()

	settleErr := ing.WaitSettled(ctx, 30*time.Second)
	drainElapsed := time.Since(recoverAt)
	require.NoError(t, settleErr, "backlog must fully drain after recovery")

	line := fmt.Sprintf("RECOVERY_DRAIN backlog=%d duplicates=%d outage_attempts=%d drain_elapsed=%s sla=30s result=PASS",
		backlog, duplicates, attemptsDuringOutage, drainElapsed.Round(time.Millisecond))
	t.Log(line)
	fmt.Println(line)

	// Hard boundary from the task: catch-up within 30 seconds.
	assert.LessOrEqual(t, drainElapsed, 30*time.Second, "backlog catch-up %s exceeds 30s", drainElapsed)
	// Our fast local timing should drain in well under a second on any sane
	// machine; this tighter guard keeps repeated runs honest.
	assert.Less(t, drainElapsed, 10*time.Second, "local recovery drain unexpectedly slow: %s", drainElapsed)

	// Exactly-once convergence: one record per payment, one transition per
	// order, all terminal Success.
	count, err := records.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, backlog, count, "no duplicate transaction records after recovery")
	assert.Equal(t, backlog, orders.TotalTransitions(), "each order transitioned exactly once")
	for i := 0; i < backlog; i++ {
		id := uint64(90000 + i)
		st, ok := orders.StatusOf(id)
		require.True(t, ok)
		assert.Equal(t, settlement.StatusSuccess, st)
		assert.Equal(t, 1, orders.TransitionCount(id))
	}

	m := ing.Metrics()
	assert.Equal(t, int64(backlog), m.Delivered, "each backlog message delivered successfully once")
	assert.Greater(t, m.Retries, int64(0), "transient failures must have been retried")

	// Phase 3: repeated redelivery after recovery must stay idempotent and
	// must not produce duplicate 落账 or transitions (I3 interaction).
	for i := 0; i < backlog; i++ {
		cb := settlement.Callback{
			Key:       fmt.Sprintf("rec-pay-%03d", i),
			OrderID:   uint64(90000 + i),
			PaymentID: fmt.Sprintf("rec-pay-%03d", i),
			Status:    settlement.StatusSuccess,
		}
		ack, err := ing.Handle(ctx, cb)
		require.NoError(t, err)
		assert.True(t, ack.Duplicate)
	}
	time.Sleep(100 * time.Millisecond)
	count, _ = records.Count(ctx)
	assert.Equal(t, backlog, count)
	assert.Equal(t, backlog, orders.TotalTransitions())
}
