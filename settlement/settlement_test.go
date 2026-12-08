package settlement

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeStatus(t *testing.T) {
	cases := map[string]Status{
		"Success": StatusSuccess, "success": StatusSuccess, "paid": StatusSuccess,
		"payment.succeeded": StatusSuccess, "PAID": StatusSuccess,
		"Failed": StatusFailed, "failed": StatusFailed, "cancelled": StatusFailed,
		"payment.failed": StatusFailed, "declined": StatusFailed,
		"": StatusPending, "pending": StatusPending, "unpaid": StatusPending,
	}
	for raw, want := range cases {
		got, ok := NormalizeStatus(raw)
		assert.True(t, ok, "expected %q recognized", raw)
		assert.Equal(t, want, got, "raw=%q", raw)
	}
	_, ok := NormalizeStatus("totally-unknown-xyz")
	assert.False(t, ok)
	assert.True(t, StatusSuccess.Terminal())
	assert.True(t, StatusFailed.Terminal())
	assert.False(t, StatusPending.Terminal())
}

func TestPercentileDuration(t *testing.T) {
	values := []time.Duration{
		time.Millisecond, 2 * time.Millisecond, 3 * time.Millisecond,
		4 * time.Millisecond, 5 * time.Millisecond,
	}
	assert.Equal(t, time.Millisecond, PercentileDuration(values, 0))
	assert.Equal(t, 5*time.Millisecond, PercentileDuration(values, 100))
	// nearest-rank p95 of 5 -> rank 5 -> max
	assert.Equal(t, 5*time.Millisecond, PercentileDuration(values, 95))
	assert.Equal(t, time.Duration(0), PercentileDuration(nil, 95))
}

func TestPendingRegistryFIFOCapAndTTL(t *testing.T) {
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	reg := NewPendingRegistry(PendingConfig{MaxEntries: 4, TTL: 100 * time.Millisecond, Now: clock.now})

	var evicted int
	for i := 1; i <= 10; i++ {
		_, ev := reg.Add(Callback{Key: fmt.Sprintf("k%d", i), OrderID: uint64(i), Status: StatusSuccess})
		evicted += len(ev)
		assert.LessOrEqual(t, reg.Len(), 4)
	}
	assert.Equal(t, 6, evicted)
	assert.Equal(t, 4, reg.Len())
	snap := reg.Snapshot()
	keys := map[string]bool{}
	for _, e := range snap {
		keys[e.Key] = true
	}
	// FIFO by insertion sequence: the four newest survive (k7..k10).
	for i := 1; i <= 6; i++ {
		assert.False(t, keys[fmt.Sprintf("k%d", i)])
	}
	for i := 7; i <= 10; i++ {
		assert.True(t, keys[fmt.Sprintf("k%d", i)])
	}

	clock.advance(101 * time.Millisecond)
	expired := reg.Expire()
	assert.Len(t, expired, 4)
	assert.Equal(t, 0, reg.Len())
	ev, ex := reg.Counters()
	assert.Equal(t, int64(6), ev)
	assert.Equal(t, int64(4), ex)
}

type fakeClock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *fakeClock) now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *fakeClock) advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = c.t.Add(d)
}

func TestMemoryOrderStoreTerminalGuard(t *testing.T) {
	ctx := context.Background()
	st := NewMemoryOrderStore()
	st.PutOrder(1, StatusPending)

	res, err := st.ApplyStatus(ctx, 1, StatusSuccess)
	require.NoError(t, err)
	assert.Equal(t, ApplyApplied, res.Outcome)

	res, err = st.ApplyStatus(ctx, 1, StatusSuccess)
	require.NoError(t, err)
	assert.Equal(t, ApplyAlreadyCurrent, res.Outcome)

	res, err = st.ApplyStatus(ctx, 1, StatusFailed)
	require.NoError(t, err)
	assert.Equal(t, ApplyTerminalLocked, res.Outcome)
	assert.Equal(t, StatusSuccess, res.Current)
	assert.Equal(t, 1, st.TransitionCount(1))

	res, err = st.ApplyStatus(ctx, 42, StatusSuccess)
	require.NoError(t, err)
	assert.Equal(t, ApplyNotFound, res.Outcome)

	// Pusher maps outcomes to the classification sentinels.
	pusher := NewMemoryOrderPusher(st)
	err = pusher.PushOrderStatus(ctx, Callback{OrderID: 42, Status: StatusSuccess})
	assert.ErrorIs(t, err, ErrOrderNotFound)
	require.NoError(t, pusher.PushOrderStatus(ctx, Callback{OrderID: 1, Status: StatusFailed}))
}

func TestIngressDuplicatesAndEarlyAttach(t *testing.T) {
	ctx := context.Background()
	orders := NewMemoryOrderStore()
	orders.PutOrder(1, StatusPending) // order 1 exists so p1 converges normally
	pusher := NewMemoryOrderPusher(orders)
	ing := NewIngress(NewMemoryRecordStore(), pusher,
		WithDispatcherTiming(5*time.Millisecond, time.Millisecond, 10*time.Millisecond, 5*time.Millisecond),
		WithPendingBounds(16, time.Second))
	defer ing.Close()

	// Duplicate key -> one effective ack, stable status.
	first, err := ing.Handle(ctx, Callback{Key: "p1", OrderID: 1, Status: StatusSuccess})
	require.NoError(t, err)
	assert.True(t, first.Effective)
	for i := 0; i < 4; i++ {
		ack, err := ing.Handle(ctx, Callback{Key: "p1", OrderID: 1, Status: StatusSuccess})
		require.NoError(t, err)
		assert.True(t, ack.Duplicate)
		assert.Equal(t, StatusSuccess, ack.Status)
	}
	// Conflicting payload on the same key returns the first result + conflict flag.
	conflict, err := ing.Handle(ctx, Callback{Key: "p1", OrderID: 1, Status: StatusFailed})
	require.NoError(t, err)
	assert.True(t, conflict.Conflict)
	assert.Equal(t, StatusSuccess, conflict.Status)

	// Early callback for a missing order parks and attaches after creation.
	_, err = ing.Handle(ctx, Callback{Key: "p2", OrderID: 2, Status: StatusSuccess})
	require.NoError(t, err)
	require.Eventually(t, func() bool { return ing.Pending().Len() == 1 }, time.Second, 5*time.Millisecond)
	orders.PutOrder(2, StatusPending)
	require.NoError(t, ing.WaitSettled(ctx, 3*time.Second))
	st, ok := orders.StatusOf(2)
	require.True(t, ok)
	assert.Equal(t, StatusSuccess, st)

	count, err := ing.Records().Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, count)
	assert.Equal(t, 2, orders.TotalTransitions())
}

func TestIngressRecoveryDrainExactlyOnce(t *testing.T) {
	ctx := context.Background()
	const n = 60
	orders := NewMemoryOrderStore()
	for i := 0; i < n; i++ {
		orders.PutOrder(uint64(1000+i), StatusPending)
	}
	flaky := NewFlakyOrderPusher(NewMemoryOrderPusher(orders))
	flaky.SetDown(true)
	ing := NewIngress(NewMemoryRecordStore(), flaky,
		WithDispatcherTiming(5*time.Millisecond, 2*time.Millisecond, 20*time.Millisecond, 5*time.Millisecond))
	defer ing.Close()

	for i := 0; i < n; i++ {
		_, err := ing.Handle(ctx, Callback{Key: fmt.Sprintf("r%d", i), OrderID: uint64(1000 + i), Status: StatusSuccess})
		require.NoError(t, err)
	}
	time.Sleep(200 * time.Millisecond)
	flaky.Recover()

	start := time.Now()
	require.NoError(t, ing.WaitSettled(ctx, 30*time.Second))
	assert.Less(t, time.Since(start), 10*time.Second)

	count, _ := ing.Records().Count(ctx)
	assert.Equal(t, n, count)
	assert.Equal(t, n, orders.TotalTransitions())
	assert.Equal(t, int64(n), ing.Metrics().Delivered)
}

func TestFlakyPusherClassification(t *testing.T) {
	inner := &countingPusher{}
	f := NewFlakyOrderPusher(inner)
	f.SetDown(true)
	err := f.PushOrderStatus(context.Background(), Callback{})
	assert.ErrorIs(t, err, ErrDownstreamUnavailable)
	f.Recover()
	require.NoError(t, f.PushOrderStatus(context.Background(), Callback{Key: "x"}))
	assert.Equal(t, int64(1), inner.calls.Load())
}

type countingPusher struct {
	calls atomic.Int64
}

func (p *countingPusher) PushOrderStatus(context.Context, Callback) error {
	p.calls.Add(1)
	return nil
}

func TestSentinelErrors(t *testing.T) {
	wrapped := fmt.Errorf("wrap: %w", ErrOrderNotFound)
	assert.True(t, errors.Is(wrapped, ErrOrderNotFound))
	nf := &NotFoundError{OrderID: 7}
	assert.True(t, errors.Is(nf, ErrOrderNotFound))
}
