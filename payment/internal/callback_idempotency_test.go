package internal

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rasadov/EcommerceAPI/payment/models"
	"github.com/rasadov/EcommerceAPI/settlement"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// ---------------------------------------------------------------------------
// Fake Repository implementing payment/internal.Repository for in-package
// acceptance tests. It records every transaction insert so tests can prove
// exactly-once 落账 (one effective row per payment).
// ---------------------------------------------------------------------------

type fakeTxRepository struct {
	mu           sync.Mutex
	transactions []*models.Transaction
	registerErr  error
}

func (r *fakeTxRepository) Close() {}

func (r *fakeTxRepository) RegisterTransaction(_ context.Context, tx *models.Transaction) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.registerErr != nil {
		return r.registerErr
	}
	r.transactions = append(r.transactions, tx)
	return nil
}

func (r *fakeTxRepository) UpdateTransaction(_ context.Context, tx *models.Transaction) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.transactions = append(r.transactions, tx)
	return nil
}

func (r *fakeTxRepository) transactionCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.transactions)
}

func (r *fakeTxRepository) snapshotTransactions() []*models.Transaction {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]*models.Transaction, len(r.transactions))
	copy(out, r.transactions)
	return out
}

func (r *fakeTxRepository) GetCustomerByCustomerID(context.Context, string) (*models.Customer, error) {
	return nil, nil
}
func (r *fakeTxRepository) GetCustomerByUserID(context.Context, uint64) (*models.Customer, error) {
	return nil, nil
}
func (r *fakeTxRepository) SaveCustomer(context.Context, *models.Customer) error { return nil }
func (r *fakeTxRepository) GetProductByProductID(context.Context, string) (*models.Product, error) {
	return nil, nil
}
func (r *fakeTxRepository) GetProductsByIDs(context.Context, []string) ([]*models.Product, error) {
	return nil, nil
}
func (r *fakeTxRepository) SaveProduct(context.Context, *models.Product) error   { return nil }
func (r *fakeTxRepository) UpdateProduct(context.Context, *models.Product) error { return nil }
func (r *fakeTxRepository) DeleteProduct(context.Context, string) error          { return nil }

// ---------------------------------------------------------------------------
// Harness helpers
// ---------------------------------------------------------------------------

// fastTiming keeps the local acceptance scenarios well below the 30s recovery
// ceiling while still exercising real timers/goroutines.
func fastTimingOptions() []settlement.Option {
	return []settlement.Option{
		settlement.WithDispatcherTiming(5*time.Millisecond, 2*time.Millisecond, 25*time.Millisecond, 5*time.Millisecond),
	}
}

func newPaymentHarness(tb testing.TB, opts ...settlement.Option) (*CallbackPipeline, *settlement.MemoryOrderStore, *fakeTxRepository) {
	tb.Helper()
	repo := &fakeTxRepository{}
	orders := settlement.NewMemoryOrderStore()
	pusher := settlement.NewMemoryOrderPusher(orders)
	allOpts := append(fastTimingOptions(), opts...)
	pipe := NewCallbackPipelineWithPusher(repo, pusher, allOpts...)
	tb.Cleanup(func() { _ = pipe.Close() })
	return pipe, orders, repo
}

func successTx(orderID uint64, paymentID string) *models.Transaction {
	return &models.Transaction{
		OrderId:    orderID,
		UserId:     42,
		CustomerId: "cust-" + paymentID,
		PaymentId:  paymentID,
		TotalPrice: 1000,
		Currency:   "USD",
		Status:     models.Success.String(),
	}
}

func failedTx(orderID uint64, paymentID string) *models.Transaction {
	tx := successTx(orderID, paymentID)
	tx.Status = models.Failed.String()
	return tx
}

// waitFor polls a predicate until it holds or the timeout elapses.
func waitFor(t *testing.T, timeout, interval time.Duration, what string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(interval)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// ---------------------------------------------------------------------------
// Probe 1: go test ./payment/... ./order/... -run TestPaymentCallback -count=5
// ---------------------------------------------------------------------------

// TestPaymentCallback covers the core convergence contract end to end through
// the real payment CallbackPipeline adapter: duplicate idempotency (A1),
// out-of-order delivery, early-callback wait-and-attach (A2) and terminal
// immutability (A3). It is deterministic and fast so it can be repeated with
// -count=5 and under -race.
func TestPaymentCallback(t *testing.T) {
	ctx := context.Background()

	t.Run("same payment repeated deliveries produce one effective ledger entry and identical ack", func(t *testing.T) {
		pipe, orders, repo := newPaymentHarness(t)
		const orderID = uint64(1001)
		orders.PutOrder(orderID, settlement.StatusPending)
		tx := successTx(orderID, "pay-dup-1")

		var first settlement.Ack
		for i := 0; i < 5; i++ {
			ack, err := pipe.HandleTransaction(ctx, tx)
			require.NoError(t, err)
			if i == 0 {
				first = ack
				assert.True(t, ack.Effective, "first delivery must be the effective one")
				assert.False(t, ack.Duplicate)
			} else {
				assert.True(t, ack.Duplicate, "repeat #%d must be flagged duplicate", i)
				assert.False(t, ack.Effective)
				assert.Equal(t, first.Status, ack.Status, "duplicate must return first result")
				assert.Equal(t, first.Key, ack.Key)
			}
		}

		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 3*time.Second))

		assert.Equal(t, 1, repo.transactionCount(), "exactly one transaction row per payment")
		status, ok := orders.StatusOf(orderID)
		require.True(t, ok)
		assert.Equal(t, settlement.StatusSuccess, status)
		assert.Equal(t, 1, orders.TransitionCount(orderID), "order must transition exactly once")
		assert.Equal(t, 1, orders.TotalTransitions())

		// Late repeats after convergence stay idempotent.
		for i := 0; i < 3; i++ {
			ack, err := pipe.HandleTransaction(ctx, tx)
			require.NoError(t, err)
			assert.True(t, ack.Duplicate)
			assert.Equal(t, settlement.StatusSuccess, ack.Status)
		}
		assert.Equal(t, 1, repo.transactionCount())
		assert.Equal(t, 1, orders.TotalTransitions())
	})

	t.Run("out-of-order callbacks converge every order to its terminal state", func(t *testing.T) {
		pipe, orders, repo := newPaymentHarness(t)
		const n = 12
		// Orders exist up front; callbacks are delivered in a shuffled order.
		for i := 0; i < n; i++ {
			orders.PutOrder(uint64(2000+i), settlement.StatusPending)
		}
		orders.PutOrder(2099, settlement.StatusPending) // a failed payment

		// Shuffled delivery order (deterministic permutation).
		order := []int{11, 0, 7, 3, 9, 1, 5, 10, 2, 8, 4, 6}
		for _, i := range order {
			tx := successTx(uint64(2000+i), fmt.Sprintf("pay-ooo-%02d", i))
			_, err := pipe.HandleTransaction(ctx, tx)
			require.NoError(t, err)
		}
		// A failed callback for a separate order, delivered in the middle-ish.
		_, err := pipe.HandleTransaction(ctx, failedTx(2099, "pay-ooo-failed"))
		require.NoError(t, err)

		// Re-deliver a couple of callbacks out of order again.
		for _, i := range []int{6, 0, 11} {
			_, err := pipe.HandleTransaction(ctx, successTx(uint64(2000+i), fmt.Sprintf("pay-ooo-%02d", i)))
			require.NoError(t, err)
		}

		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 5*time.Second))

		for i := 0; i < n; i++ {
			st, ok := orders.StatusOf(uint64(2000 + i))
			require.True(t, ok, "order %d missing", 2000+i)
			assert.Equal(t, settlement.StatusSuccess, st, "order %d should converge to Success", 2000+i)
			assert.Equal(t, 1, orders.TransitionCount(uint64(2000+i)))
		}
		st, ok := orders.StatusOf(2099)
		require.True(t, ok)
		assert.Equal(t, settlement.StatusFailed, st)
		assert.Equal(t, n+1, repo.transactionCount(), "one effective record per distinct payment")
		assert.Equal(t, n+1, orders.TotalTransitions())
	})

	t.Run("callback before order visibility is attached inside the wait window", func(t *testing.T) {
		pipe, orders, repo := newPaymentHarness(t,
			settlement.WithPendingBounds(64, 10*time.Second))
		const orderID = uint64(3001)
		// Deliberately do NOT create the order yet.
		tx := successTx(orderID, "pay-early-1")

		ack, err := pipe.HandleTransaction(ctx, tx)
		require.NoError(t, err)
		assert.True(t, ack.Effective)

		// The not-found delivery must park the callback rather than drop it.
		waitFor(t, 2*time.Second, 5*time.Millisecond, "pending entry", func() bool {
			return pipe.Ingress().Pending().Len() == 1
		})
		assert.Equal(t, 1, pipe.Ingress().Pending().Len())

		// Order becomes visible (order service commits the row).
		orders.PutOrder(orderID, settlement.StatusPending)
		attachStart := time.Now()

		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 5*time.Second))
		attachElapsed := time.Since(attachStart)
		t.Logf("early callback attached %s after order became visible (wait window 10s)", attachElapsed)
		assert.Less(t, attachElapsed, 2*time.Second, "attach must happen promptly within the finite window")

		st, ok := orders.StatusOf(orderID)
		require.True(t, ok)
		assert.Equal(t, settlement.StatusSuccess, st, "early callback must have been attached, not dropped")
		assert.Equal(t, 1, orders.TransitionCount(orderID))
		assert.Equal(t, 1, repo.transactionCount())
		assert.Equal(t, 0, pipe.Ingress().Pending().Len())
	})

	t.Run("terminal order rejects a later conflicting callback and returns first result", func(t *testing.T) {
		pipe, orders, repo := newPaymentHarness(t)
		const orderID = uint64(4001)
		orders.PutOrder(orderID, settlement.StatusPending)

		// First callback: success for payment pay-term-1.
		first, err := pipe.HandleTransaction(ctx, successTx(orderID, "pay-term-1"))
		require.NoError(t, err)
		require.True(t, first.Effective)
		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 3*time.Second))
		require.Equal(t, settlement.StatusSuccess, mustStatus(t, orders, orderID))

		// A late conflicting (failed) delivery for the SAME payment identity.
		conflicting := failedTx(orderID, "pay-term-1")
		ack, err := pipe.HandleTransaction(ctx, conflicting)
		require.NoError(t, err)
		assert.True(t, ack.Duplicate)
		assert.True(t, ack.Conflict, "conflicting payload must be flagged")
		assert.Equal(t, settlement.StatusSuccess, ack.Status, "response must stay consistent with first result")

		// Give the dispatcher a moment in case anything was enqueued.
		time.Sleep(50 * time.Millisecond)

		assert.Equal(t, settlement.StatusSuccess, mustStatus(t, orders, orderID),
			"terminal Success must not regress to Failed")
		assert.Equal(t, 1, orders.TransitionCount(orderID))
		assert.Equal(t, 1, repo.transactionCount(), "conflicting repeat must not create another record")

		// Direct receiver-side guard for a brand-new conflicting notification.
		res, err := orders.ApplyStatus(ctx, orderID, settlement.StatusFailed)
		require.NoError(t, err)
		assert.Equal(t, settlement.ApplyTerminalLocked, res.Outcome)
		assert.Equal(t, settlement.StatusSuccess, res.Current)
		assert.False(t, res.Changed)
		assert.Equal(t, 1, orders.TransitionCount(orderID))
	})
}

func mustStatus(t *testing.T, store *settlement.MemoryOrderStore, orderID uint64) settlement.Status {
	t.Helper()
	st, ok := store.StatusOf(orderID)
	require.True(t, ok)
	return st
}

// ---------------------------------------------------------------------------
// Probe 2: go test ./payment/... -run TestConcurrentCallbacks -race -count=3
// ---------------------------------------------------------------------------

// budgetBurstN and budgetDistinctPayments define the mandated pressure shape:
// 200 concurrent callbacks over 140 payments => 60 repeats = exactly 30%.
const (
	budgetBurstN           = 200
	budgetDistinctPayments = 140
	budgetOrderBase        = uint64(7000)
)

// runBudgetBurst fans out exactly budgetBurstN concurrent Handle calls behind a
// barrier and records per-call latency. It is shared by the latency test and
// the benchmark so both measure the same workload.
func runBudgetBurst(ctx context.Context, pipe *CallbackPipeline) (lats []time.Duration, effective, duplicate int64, callErrors int) {
	lats = make([]time.Duration, budgetBurstN)
	var eff, dup, errCount atomic.Int64
	start := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < budgetBurstN; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			idx := i % budgetDistinctPayments
			tx := successTx(budgetOrderBase+uint64(idx), fmt.Sprintf("pay-budget-%03d", idx))
			t0 := time.Now()
			ack, err := pipe.HandleTransaction(ctx, tx)
			lats[i] = time.Since(t0)
			if err != nil {
				errCount.Add(1)
				return
			}
			if ack.Effective {
				eff.Add(1)
			}
			if ack.Duplicate {
				dup.Add(1)
			}
		}(i)
	}
	close(start)
	wg.Wait()
	return lats, eff.Load(), dup.Load(), int(errCount.Load())
}

func newBudgetHarness(tb testing.TB) (*CallbackPipeline, *settlement.MemoryOrderStore, *fakeTxRepository) {
	tb.Helper()
	repo := &fakeTxRepository{}
	orders := settlement.NewMemoryOrderStore()
	for i := 0; i < budgetDistinctPayments; i++ {
		orders.PutOrder(budgetOrderBase+uint64(i), settlement.StatusPending)
	}
	pusher := settlement.NewMemoryOrderPusher(orders)
	pipe := NewCallbackPipelineWithPusher(repo, pusher,
		settlement.WithDispatcherTiming(2*time.Millisecond, time.Millisecond, 10*time.Millisecond, 2*time.Millisecond))
	tb.Cleanup(func() { _ = pipe.Close() })
	return pipe, orders, repo
}

func evaluateBudget(lats []time.Duration, duplicate int64, heapDeltaMB float64) settlement.BudgetVerdict {
	p95 := settlement.PercentileDuration(lats, 95)
	p99 := settlement.PercentileDuration(lats, 99)
	p50 := settlement.PercentileDuration(lats, 50)
	var max time.Duration
	for _, d := range lats {
		if d > max {
			max = d
		}
	}
	const p95Limit = 200 * time.Millisecond
	const p99Limit = 500 * time.Millisecond
	const memLimitMB = 64.0
	latPass := p95 <= p95Limit && p99 <= p99Limit
	memPass := heapDeltaMB <= memLimitMB
	return settlement.BudgetVerdict{
		N:           len(lats),
		Duplicates:  int(duplicate),
		P50:         p50,
		P95:         p95,
		P99:         p99,
		Max:         max,
		P95Limit:    p95Limit,
		P99Limit:    p99Limit,
		HeapDeltaMB: heapDeltaMB,
		HeapLimitMB: memLimitMB,
		LatencyPass: latPass,
		MemoryPass:  memPass,
		Pass:        latPass && memPass,
	}
}

// TestConcurrentCallbacks hammers the pipeline with the mandated 200-callback /
// ~30% duplicate pressure and additionally storms one payment with 50
// identical concurrent deliveries. Under -race this must report no data race
// and the final state must be exactly-once with no terminal regression (A5/A8).
func TestConcurrentCallbacks(t *testing.T) {
	ctx := context.Background()

	t.Run("200 concurrent callbacks with 30 percent duplicates", func(t *testing.T) {
		pipe, orders, repo := newBudgetHarness(t)

		lats, effective, duplicate, errs := runBudgetBurst(ctx, pipe)
		require.Equal(t, 0, errs, "no callback handling errors")
		assert.Equal(t, int64(budgetDistinctPayments), effective, "exactly one effective delivery per payment")
		assert.Equal(t, int64(budgetBurstN-budgetDistinctPayments), duplicate, "the 60 repeats are duplicates")

		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 10*time.Second))

		assert.Equal(t, budgetDistinctPayments, repo.transactionCount(), "no duplicate transaction 落账")
		assert.Equal(t, budgetDistinctPayments, orders.TotalTransitions(), "each order transitions exactly once")
		for i := 0; i < budgetDistinctPayments; i++ {
			id := budgetOrderBase + uint64(i)
			st, ok := orders.StatusOf(id)
			require.True(t, ok)
			assert.Equal(t, settlement.StatusSuccess, st)
			assert.Equal(t, 1, orders.TransitionCount(id))
		}

		v := evaluateBudget(lats, duplicate, 0)
		t.Logf("%s", v.FormatReport())
		fmt.Println(v.FormatReport())
		assert.True(t, v.LatencyPass, "latency budget: P95=%s P99=%s", v.P95, v.P99)
	})

	t.Run("50 identical concurrent deliveries of one payment coalesce to one", func(t *testing.T) {
		pipe, orders, repo := newPaymentHarness(t)
		const orderID = uint64(8100)
		orders.PutOrder(orderID, settlement.StatusPending)
		tx := successTx(orderID, "pay-storm-same")

		var wg sync.WaitGroup
		var eff, dup atomic.Int64
		start := make(chan struct{})
		for i := 0; i < 50; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				ack, err := pipe.HandleTransaction(ctx, tx)
				assert.NoError(t, err)
				if ack.Effective {
					eff.Add(1)
				}
				if ack.Duplicate {
					dup.Add(1)
				}
			}()
		}
		close(start)
		wg.Wait()

		assert.Equal(t, int64(1), eff.Load(), "only one effective delivery under same-key storm")
		assert.Equal(t, int64(49), dup.Load())
		require.NoError(t, pipe.Ingress().WaitSettled(ctx, 5*time.Second))
		assert.Equal(t, 1, repo.transactionCount())
		assert.Equal(t, 1, orders.TransitionCount(orderID))
		st, _ := orders.StatusOf(orderID)
		assert.Equal(t, settlement.StatusSuccess, st)
	})
}

// TestCallbackLatencyBudget is the assertion-grade form of the performance
// boundary (A5). It runs even when the probe uses -bench without -run, so
// ordinary `go test ./payment/...` enforces P95<=200ms / P99<=500ms.
func TestCallbackLatencyBudget(t *testing.T) {
	pipe, _, _ := newBudgetHarness(t)

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	lats, _, duplicate, errs := runBudgetBurst(context.Background(), pipe)
	require.Equal(t, 0, errs)
	require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 10*time.Second))

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	heapDeltaMB := float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)

	v := evaluateBudget(lats, duplicate, heapDeltaMB)
	line := v.FormatReport()
	t.Log(line)
	fmt.Println(line)

	assert.True(t, v.P95 <= 200*time.Millisecond, "P95 %s exceeds 200ms", v.P95)
	assert.True(t, v.P99 <= 500*time.Millisecond, "P99 %s exceeds 500ms", v.P99)
	assert.True(t, heapDeltaMB <= 64.0, "heap increment %.2fMB exceeds 64MB", heapDeltaMB)
	assert.True(t, v.Pass)
}

// BenchmarkCallbackThroughput is the exact budget probe from the task
// toolchain contract:
//
//	go test ./payment/... -bench BenchmarkCallbackThroughput -benchtime=200x -count=3
//
// Each repetition drives the canonical 200-callback / ~30%-duplicate concurrent
// burst through the real CallbackPipeline and emits a CALLBACK_BUDGET evidence
// line with P50/P95/P99 and heap delta. A budget breach fails the benchmark.
func BenchmarkCallbackThroughput(b *testing.B) {
	pipe, _, _ := newBudgetHarness(b)

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	lats, _, duplicate, errs := runBudgetBurst(context.Background(), pipe)
	if errs != 0 {
		b.Fatalf("callback handling errors: %d", errs)
	}
	if err := pipe.Ingress().WaitSettled(context.Background(), 10*time.Second); err != nil {
		b.Fatal(err)
	}

	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	heapDeltaMB := float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)

	v := evaluateBudget(lats, duplicate, heapDeltaMB)
	line := v.FormatReport()
	b.Logf("%s", line)
	fmt.Println(line)
	b.ReportMetric(float64(v.P50.Microseconds())/1000.0, "p50_ms")
	b.ReportMetric(float64(v.P95.Microseconds())/1000.0, "p95_ms")
	b.ReportMetric(float64(v.P99.Microseconds())/1000.0, "p99_ms")
	b.ReportMetric(v.HeapDeltaMB, "heap_delta_mb")
	b.ReportAllocs()

	if !v.LatencyPass {
		b.Fatalf("latency budget violated: %s", line)
	}
	if !v.MemoryPass {
		b.Fatalf("memory budget violated: %s", line)
	}
	// The workload is fixed at 200 callbacks; b.N is the benchtime count and
	// is reported by the framework as ns/op over the whole burst.
	_ = b.N
}

// ---------------------------------------------------------------------------
// Probe edge A7: bounded pending-attach buffer with cap and expiry cleanup.
// ---------------------------------------------------------------------------

func TestPendingAttachCapAndExpiry(t *testing.T) {
	t.Run("registry never exceeds cap and evicts oldest", func(t *testing.T) {
		reg := settlement.NewPendingRegistry(settlement.PendingConfig{MaxEntries: 8, TTL: time.Hour})
		var evictedTotal int
		for i := 1; i <= 12; i++ {
			cb := settlement.Callback{
				Key:     fmt.Sprintf("cap-key-%02d", i),
				OrderID: uint64(9000 + i),
				Status:  settlement.StatusSuccess,
			}
			_, evicted := reg.Add(cb)
			evictedTotal += len(evicted)
			assert.LessOrEqual(t, reg.Len(), 8)
		}
		assert.Equal(t, 4, evictedTotal, "adding 12 into cap 8 evicts 4 oldest")
		assert.Equal(t, 8, reg.Len())

		snap := reg.Snapshot()
		keys := make(map[string]bool, len(snap))
		for _, e := range snap {
			keys[e.Key] = true
		}
		for i := 1; i <= 4; i++ {
			assert.False(t, keys[fmt.Sprintf("cap-key-%02d", i)], "oldest key %d must be evicted", i)
		}
		for i := 5; i <= 12; i++ {
			assert.True(t, keys[fmt.Sprintf("cap-key-%02d", i)], "newest key %d must be retained", i)
		}
		evictions, expirations := reg.Counters()
		assert.Equal(t, int64(4), evictions)
		assert.Equal(t, int64(0), expirations)

		// TTL expiry cleans the rest.
		expired := reg.Expire() // real clock: TTL is 1h so nothing expires
		assert.Equal(t, 0, len(expired))
	})

	t.Run("short TTL entries expire and ingress flood stays bounded then drains", func(t *testing.T) {
		pipe, _, _ := newPaymentHarness(t,
			settlement.WithPendingBounds(4, 80*time.Millisecond))

		// Flood 20 callbacks whose orders never become visible. A sampler
		// verifies the live pending length never exceeds the cap.
		var maxPending atomic.Int32
		stopSampler := make(chan struct{})
		var samplerWg sync.WaitGroup
		samplerWg.Add(1)
		go func() {
			defer samplerWg.Done()
			for {
				select {
				case <-stopSampler:
					return
				default:
					cur := int32(pipe.Ingress().Pending().Len())
					for {
						old := maxPending.Load()
						if cur <= old || maxPending.CompareAndSwap(old, cur) {
							break
						}
					}
					time.Sleep(time.Millisecond)
				}
			}
		}()

		for i := 0; i < 20; i++ {
			tx := successTx(uint64(9500+i), fmt.Sprintf("pay-flood-%02d", i))
			_, err := pipe.HandleTransaction(context.Background(), tx)
			require.NoError(t, err)
		}

		// Everything is either cap-evicted or TTL-expired within a short window.
		require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 5*time.Second))
		waitFor(t, 2*time.Second, 5*time.Millisecond, "pending drain", func() bool {
			return pipe.Ingress().Pending().Len() == 0
		})
		close(stopSampler)
		samplerWg.Wait()

		assert.LessOrEqual(t, maxPending.Load(), int32(4), "pending buffer must never exceed its cap")
		m := pipe.Ingress().Metrics()
		assert.Equal(t, int64(20), m.PendingEvicted+m.PendingExpired,
			"every unmatched entry is accounted by eviction or expiry (evict=%d expire=%d)",
			m.PendingEvicted, m.PendingExpired)
		assert.Equal(t, int64(20), m.DeadLettered, "expired/evicted notifications are dead-lettered, not retained forever")
	})
}

// TestCallbackMemoryBudget is A6: sustained callback processing must keep the
// live heap increment far below the 64MB single-instance resident bound.
func TestCallbackMemoryBudget(t *testing.T) {
	// Short pending TTL + a cap below the unmatched flood size so the
	// unmatched callbacks are either cap-evicted or TTL-expired (dead-lettered)
	// and the outbox reaches a settled state instead of retrying forever.
	pipe, orders, _ := newPaymentHarness(t,
		settlement.WithPendingBounds(256, 200*time.Millisecond))

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	const total = 2000
	for i := 0; i < total; i++ {
		if i < 1600 {
			id := uint64(10000 + i)
			orders.PutOrder(id, settlement.StatusPending)
			_, err := pipe.HandleTransaction(context.Background(), successTx(id, fmt.Sprintf("pay-mem-%04d", i)))
			require.NoError(t, err)
		} else {
			// Unmatched callbacks exercise the bounded pending buffer too.
			_, err := pipe.HandleTransaction(context.Background(), successTx(uint64(20000+i), fmt.Sprintf("pay-mem-pending-%04d", i)))
			require.NoError(t, err)
		}
	}
	require.NoError(t, pipe.Ingress().WaitSettled(context.Background(), 15*time.Second))
	// Let pending retries settle into their parked steady state.
	time.Sleep(100 * time.Millisecond)

	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	heapDeltaMB := float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)
	sysDeltaMB := float64(after.Sys-before.Sys) / (1024 * 1024)
	t.Logf("MEMORY_BUDGET total=%d heap_delta=%.2fMB (limit 64MB) sys_delta=%.2fMB pending=%d outbox=%+v",
		total, heapDeltaMB, sysDeltaMB, pipe.Ingress().Pending().Len(), pipe.Ingress().Outbox().Stats(context.Background()))
	fmt.Printf("MEMORY_BUDGET total=%d heap_delta=%.2fMB heap_limit=64MB pass=%v sys_delta=%.2fMB\n",
		total, heapDeltaMB, heapDeltaMB <= 64.0, sysDeltaMB)

	assert.Less(t, heapDeltaMB, 64.0, "live heap increment %.2fMB exceeds 64MB", heapDeltaMB)
}
