// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT

package stun

import (
	"errors"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pion/stun/v5/internal/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// eventRecorder is a goroutine-safe Handler that records every notification
// keyed by transaction id. It is the oracle for the exactly-once contract.
type eventRecorder struct {
	mu        sync.Mutex
	counts    map[transactionID]int
	firstErr  map[transactionID]error
	total     atomic.Int64
	messageEv atomic.Int64
}

func newEventRecorder() *eventRecorder {
	return &eventRecorder{
		counts:   make(map[transactionID]int),
		firstErr: make(map[transactionID]error),
	}
}

func (r *eventRecorder) handler() Handler {
	return func(e Event) {
		r.total.Add(1)
		if e.Message != nil {
			r.messageEv.Add(1)
		}
		r.mu.Lock()
		r.counts[e.TransactionID]++
		if _, ok := r.firstErr[e.TransactionID]; !ok {
			r.firstErr[e.TransactionID] = e.Error
		}
		r.mu.Unlock()
	}
}

func (r *eventRecorder) count(id transactionID) int {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.counts[id]
}

func (r *eventRecorder) errFor(id transactionID) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.firstErr[id]
}

// assertExactlyOnce fails unless every id was notified exactly once and no
// other id was recorded.
func (r *eventRecorder) assertExactlyOnce(t *testing.T, ids []transactionID) {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	assert.Lenf(t, r.counts, len(ids), "unexpected set of notified transactions")
	for _, id := range ids {
		assert.Equalf(t, 1, r.counts[id],
			"transaction %x notified %d times, want exactly once", id, r.counts[id])
	}
}

// stunMessageFor builds an encoded STUN message carrying id.
func stunMessageFor(t *testing.T, id transactionID, mt MessageType) *Message {
	t.Helper()
	m := MustBuild(NewTransactionIDSetter(id), mt)
	m.Encode()

	return m
}

func percentileDuration(xs []time.Duration, p float64) time.Duration {
	ordered := append([]time.Duration(nil), xs...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	rank := int(math.Ceil(p*float64(len(ordered)))) - 1
	if rank < 0 {
		rank = 0
	}
	if rank >= len(ordered) {
		rank = len(ordered) - 1
	}

	return ordered[rank]
}

func heapAllocBytes() uint64 {
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	return ms.HeapAlloc
}

// TestAgentClose covers the overall-shutdown terminal path: every registered
// transaction must receive exactly one ErrAgentClosed notification before
// Close returns, no callback may fire afterwards, and all post-close
// operations must return ErrAgentClosed instead of panicking.
func TestAgentClose(t *testing.T) {
	t.Run("all transactions notified once and agent becomes closed", func(t *testing.T) {
		rec := newEventRecorder()
		a := NewAgent(rec.handler())

		const n = 200
		ids := make([]transactionID, n)
		for i := range ids {
			ids[i] = NewTransactionID()
			require.NoError(t, a.Start(ids[i], time.Now().Add(time.Hour)))
		}

		require.NoError(t, a.Close())

		rec.assertExactlyOnce(t, ids)
		assert.Equal(t, int64(n), rec.total.Load())
		for _, id := range ids {
			assert.ErrorIs(t, rec.errFor(id), ErrAgentClosed, "%x must get close error", id)
		}

		// Agent has no background goroutines; nothing may notify after Close.
		time.Sleep(20 * time.Millisecond)
		assert.Equal(t, int64(n), rec.total.Load(), "callback fired after Close returned")

		// Post-close registration / reclamation / control calls are errors.
		fresh := NewTransactionID()
		assert.ErrorIs(t, a.Start(fresh, time.Now()), ErrAgentClosed)
		assert.ErrorIs(t, a.Collect(time.Now()), ErrAgentClosed)
		assert.ErrorIs(t, a.Stop(ids[0]), ErrAgentClosed)
		assert.ErrorIs(t, a.StopWithError(ids[0], ErrTransactionStopped), ErrAgentClosed)
		msg := New()
		msg.TransactionID = ids[0]
		assert.ErrorIs(t, a.Process(msg), ErrAgentClosed)
		assert.ErrorIs(t, a.SetHandler(NoopHandler()), ErrAgentClosed)

		// Repeated Close is a normal error, never a panic.
		assert.ErrorIs(t, a.Close(), ErrAgentClosed)
		assert.ErrorIs(t, a.Close(), ErrAgentClosed)
	})

	t.Run("empty agent with nil handler", func(t *testing.T) {
		a := NewAgent(nil)
		require.NoError(t, a.Close())
		assert.ErrorIs(t, a.Close(), ErrAgentClosed)
		assert.ErrorIs(t, a.Start(NewTransactionID(), time.Time{}), ErrAgentClosed)
		assert.ErrorIs(t, a.Collect(time.Now()), ErrAgentClosed)
	})

	t.Run("handler re-entering agent cannot deadlock", func(t *testing.T) {
		a := NewAgent(nil)
		a.SetHandler(func(Event) {
			// These re-entrant calls happen while Close is delivering its
			// notifications without holding the lock. Every one must either
			// succeed (none can, the agent is closing) or return an error.
			_ = a.Close()
			_ = a.Start(NewTransactionID(), time.Now())
			_ = a.Collect(time.Now())
			_ = a.Stop(NewTransactionID())
			_ = a.SetHandler(NoopHandler())
		})
		for range 50 {
			require.NoError(t, a.Start(NewTransactionID(), time.Now().Add(time.Hour)))
		}

		done := make(chan struct{})
		go func() {
			_ = a.Close()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatal("Close deadlocked while handler re-entered the Agent")
		}
	})
}

// TestAgentConcurrent exercises the mutual exclusion of the four terminal
// paths under heavy concurrency. With -race -count=20 this is the primary
// repeated concurrency probe.
func TestAgentConcurrent(t *testing.T) {
	t.Run("same transaction id registration storm", func(t *testing.T) {
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		id := NewTransactionID()

		const goroutines = 64
		start := make(chan struct{})
		errs := make(chan error, goroutines)
		var wg sync.WaitGroup
		for range goroutines {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				errs <- a.Start(id, time.Now().Add(time.Hour))
			}()
		}
		close(start)
		wg.Wait()
		close(errs)

		var ok, exists, other int64
		for err := range errs {
			switch {
			case err == nil:
				atomic.AddInt64(&ok, 1)
			case errors.Is(err, ErrTransactionExists):
				atomic.AddInt64(&exists, 1)
			default:
				atomic.AddInt64(&other, 1)
				t.Errorf("unexpected Start error: %v", err)
			}
		}
		assert.Equal(t, int64(1), ok, "exactly one concurrent registration must succeed")
		assert.Equal(t, int64(goroutines-1), exists)
		assert.Equal(t, int64(0), other)

		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, []transactionID{id})
	})

	t.Run("unique ids registered concurrently", func(t *testing.T) {
		const n = 1000
		rec := newEventRecorder()
		a := NewAgent(rec.handler())

		ids := make([]transactionID, n)
		var wg sync.WaitGroup
		for i := range n {
			ids[i] = NewTransactionID()
			wg.Add(1)
			go func(id transactionID) {
				defer wg.Done()
				_ = a.Start(id, time.Now().Add(time.Hour))
			}(ids[i])
		}
		wg.Wait()
		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, ids)
	})

	t.Run("collect racing process", func(t *testing.T) {
		const n = 300
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		ids := make([]transactionID, n)
		past := time.Now().Add(-time.Hour)
		for i := range ids {
			ids[i] = NewTransactionID()
			require.NoError(t, a.Start(ids[i], past))
		}

		barrier := make(chan struct{})
		var wg sync.WaitGroup
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-barrier
				_ = a.Collect(time.Now().Add(time.Hour))
			}()
		}
		for _, id := range ids {
			wg.Add(1)
			go func(id transactionID) {
				defer wg.Done()
				<-barrier
				m := New()
				m.TransactionID = id
				_ = a.Process(m)
			}(id)
		}
		close(barrier)
		wg.Wait()

		// Any survivor is closed here; accounting must still be exactly one.
		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, ids)
		assert.Equal(t, int64(n), rec.total.Load())
	})

	t.Run("stop racing process per transaction", func(t *testing.T) {
		const n = 300
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		ids := make([]transactionID, n)
		for i := range ids {
			ids[i] = NewTransactionID()
			require.NoError(t, a.Start(ids[i], time.Now().Add(time.Hour)))
		}

		barrier := make(chan struct{})
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Add(2)
			go func(id transactionID) {
				defer wg.Done()
				<-barrier
				_ = a.Stop(id)
			}(id)
			go func(id transactionID) {
				defer wg.Done()
				<-barrier
				m := New()
				m.TransactionID = id
				_ = a.Process(m)
			}(id)
		}
		close(barrier)
		wg.Wait()

		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, ids)
		assert.Equal(t, int64(n), rec.total.Load())
	})

	t.Run("close racing every terminal path", func(t *testing.T) {
		const n = 500
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		ids := make([]transactionID, n)
		for i := range ids {
			ids[i] = NewTransactionID()
			if i%2 == 0 {
				require.NoError(t, a.Start(ids[i], time.Now().Add(-time.Hour)))
			} else {
				require.NoError(t, a.Start(ids[i], time.Now().Add(time.Hour)))
			}
		}

		barrier := make(chan struct{})
		var wg sync.WaitGroup
		for _, id := range ids {
			wg.Add(1)
			go func(id transactionID) {
				defer wg.Done()
				<-barrier
				m := New()
				m.TransactionID = id
				_ = a.Process(m)
			}(id)
		}
		for i := 0; i < n; i += 2 {
			wg.Add(1)
			go func(id transactionID) {
				defer wg.Done()
				<-barrier
				_ = a.Stop(id)
			}(ids[i])
		}
		for range 3 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-barrier
				_ = a.Collect(time.Now().Add(time.Hour))
			}()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			_ = a.Close()
		}()

		close(barrier)
		wg.Wait()

		rec.assertExactlyOnce(t, ids)
		assert.Equal(t, int64(n), rec.total.Load())
		assert.ErrorIs(t, a.Start(NewTransactionID(), time.Now()), ErrAgentClosed)
		assert.ErrorIs(t, a.Collect(time.Now()), ErrAgentClosed)
	})
}

// runBudgetRound executes one 5000-transaction reclaim scenario: 3000
// transactions are already due at gcTime (including one whose deadline is
// exactly gcTime) and 2000 remain live. It returns the Collect latency and
// verifies notification accounting for the whole round.
func runBudgetRound(t *testing.T, round int) time.Duration {
	t.Helper()
	rec := newEventRecorder()
	a := NewAgent(rec.handler())

	const total = 5000
	const expiredCount = 3000
	const liveCount = total - expiredCount

	gc := time.Unix(1_700_000_000+int64(round)*3600, 0).UTC()
	allIDs := make([]transactionID, 0, total)
	expiredIDs := make([]transactionID, 0, expiredCount)

	// Boundary transaction: deadline exactly equal to the reclamation instant.
	boundary := transactionID{
		0x01, 0x02, 0x03, 0x04, 0x05, 0x06,
		0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C,
	}
	require.NoError(t, a.Start(boundary, gc))
	allIDs = append(allIDs, boundary)
	expiredIDs = append(expiredIDs, boundary)

	for i := 1; i < expiredCount; i++ {
		id := NewTransactionID()
		// Strictly before gcTime.
		deadline := gc.Add(-time.Duration(i) * time.Millisecond)
		require.NoError(t, a.Start(id, deadline))
		allIDs = append(allIDs, id)
		expiredIDs = append(expiredIDs, id)
	}

	liveIDs := make([]transactionID, 0, liveCount)
	for range liveCount {
		id := NewTransactionID()
		require.NoError(t, a.Start(id, gc.Add(time.Hour)))
		allIDs = append(allIDs, id)
		liveIDs = append(liveIDs, id)
	}
	require.Len(t, allIDs, total)

	// The measured operation: one batch reclamation of the expired set.
	started := time.Now()
	require.NoError(t, a.Collect(gc))
	latency := time.Since(started)

	// Every expired transaction, including the exact-boundary one, got one
	// timeout notification; no live transaction was reaped.
	for _, id := range expiredIDs {
		assert.Equalf(t, 1, rec.count(id), "expired %x notified %d times", id, rec.count(id))
		assert.ErrorIsf(t, rec.errFor(id), ErrTransactionTimeOut, "%x", id)
	}
	assert.Equal(t, 1, rec.count(boundary), "deadline == gcTime must be reaped")
	assert.ErrorIs(t, rec.errFor(boundary), ErrTransactionTimeOut)

	a.mux.Lock()
	active := len(a.transactions)
	a.mux.Unlock()
	assert.Equal(t, liveCount, active, "only the 3000 expired transactions may be removed")

	// Shutdown drains the remaining live transactions with close notices;
	// after it the active registry is empty.
	require.NoError(t, a.Close())
	a.mux.Lock()
	activeAfterClose := len(a.transactions)
	a.mux.Unlock()
	assert.Equal(t, 0, activeAfterClose)

	rec.assertExactlyOnce(t, allIDs)
	assert.Equal(t, int64(total), rec.total.Load())
	for _, id := range liveIDs {
		assert.ErrorIs(t, rec.errFor(id), ErrAgentClosed)
	}

	return latency
}

// TestAgentCollectBudget is the performance/recovery budget probe: 20 rounds
// of 5000 transactions (3000 expired) must keep the P95 single-reclaim
// latency at or below 50ms, leave zero active transactions after the round,
// and never duplicate or miss a notification. The resident-heap growth over
// the whole 20-round stress must stay within 32MiB.
func TestAgentCollectBudget(t *testing.T) {
	const (
		rounds   = 20
		p95Limit = 50 * time.Millisecond
		memLimit = 32 << 20 // 32 MiB
	)

	// Warm up caches and GC before measuring.
	runBudgetRound(t, -1)
	runtime.GC()

	before := heapAllocBytes()
	latencies := make([]time.Duration, 0, rounds)
	for round := range rounds {
		latencies = append(latencies, runBudgetRound(t, round))
	}
	runtime.GC()
	after := heapAllocBytes()

	p95 := percentileDuration(latencies, 0.95)
	var worst time.Duration
	for _, d := range latencies {
		if d > worst {
			worst = d
		}
	}
	heapDelta := int64(after) - int64(before)
	t.Logf("Collect budget over %d rounds: P95=%s worst=%s heapAllocDelta=%d KiB",
		rounds, p95, worst, heapDelta/1024)

	// Timing and memory budgets are meaningful for normal builds; under the
	// race detector instrumentation inflates both, so keep the functional
	// accounting assertions above and relax only the numeric thresholds.
	if !testutil.Race {
		assert.LessOrEqualf(t, p95, p95Limit, "P95 reclaim latency %s exceeds %s", p95, p95Limit)
		assert.LessOrEqualf(t, heapDelta, int64(memLimit),
			"resident heap growth %d bytes exceeds %d", heapDelta, memLimit)
	}
}

// TestAgentDeadlineBoundaryInclusive verifies the equality edge: a deadline
// exactly equal to the Collect time is reaped, while a later deadline is not.
func TestAgentDeadlineBoundaryInclusive(t *testing.T) {
	rec := newEventRecorder()
	a := NewAgent(rec.handler())

	gc := time.Date(2026, time.December, 9, 12, 0, 0, 0, time.UTC)
	equalID := NewTransactionID()
	laterID := NewTransactionID()
	require.NoError(t, a.Start(equalID, gc))
	require.NoError(t, a.Start(laterID, gc.Add(time.Second)))

	require.NoError(t, a.Collect(gc))

	assert.Equal(t, 1, rec.count(equalID), "deadline equal to gcTime must be collected")
	assert.ErrorIs(t, rec.errFor(equalID), ErrTransactionTimeOut)
	assert.Equal(t, 0, rec.count(laterID), "deadline after gcTime must survive")

	require.NoError(t, a.Close())
	assert.Equal(t, 1, rec.count(laterID))
	assert.ErrorIs(t, rec.errFor(laterID), ErrAgentClosed)
	rec.assertExactlyOnce(t, []transactionID{equalID, laterID})
}

// TestAgentLateResponseAfterTerminal verifies that a response arriving for a
// transaction that was already stopped or timed out never triggers another
// callback.
func TestAgentLateResponseAfterTerminal(t *testing.T) {
	t.Run("after explicit stop", func(t *testing.T) {
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		id := NewTransactionID()
		require.NoError(t, a.Start(id, time.Now().Add(time.Hour)))
		require.NoError(t, a.Stop(id))
		require.NoError(t, a.Process(stunMessageFor(t, id, BindingSuccess)))

		assert.Equal(t, 1, rec.count(id))
		assert.ErrorIs(t, rec.errFor(id), ErrTransactionStopped)
		assert.Equal(t, int64(0), rec.messageEv.Load(), "late response must not be delivered")
		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, []transactionID{id})
	})

	t.Run("after timeout reclaim", func(t *testing.T) {
		rec := newEventRecorder()
		a := NewAgent(rec.handler())
		id := NewTransactionID()
		require.NoError(t, a.Start(id, time.Now().Add(-time.Hour)))
		require.NoError(t, a.Collect(time.Now()))
		require.NoError(t, a.Process(stunMessageFor(t, id, BindingSuccess)))

		assert.Equal(t, 1, rec.count(id))
		assert.ErrorIs(t, rec.errFor(id), ErrTransactionTimeOut)
		assert.Equal(t, int64(0), rec.messageEv.Load(), "late response after timeout must not be delivered")
		require.NoError(t, a.Close())
		rec.assertExactlyOnce(t, []transactionID{id})
	})
}

// TestAgentProcessDeliversEncodedMessage is an integration check that the
// normal-response path still carries a real encoded STUN message and that
// the protocol codec round-trips unchanged through the Agent.
func TestAgentProcessDeliversEncodedMessage(t *testing.T) {
	id := NewTransactionID()
	original := stunMessageFor(t, id, BindingSuccess)

	var got *Message
	a := NewAgent(func(e Event) {
		require.NoError(t, e.Error)
		assert.Equal(t, id, e.TransactionID)
		got = e.Message
	})
	require.NoError(t, a.Start(id, time.Now().Add(time.Hour)))
	require.NoError(t, a.Process(original))
	require.NoError(t, a.Close())

	require.NotNil(t, got)
	decoded := New()
	require.NoError(t, Decode(got.Raw, decoded))
	assert.Equal(t, id, decoded.TransactionID)
	assert.Equal(t, original.Type, decoded.Type)
	assert.True(t, decoded.Equal(original), "decoded message must equal the encoded one")
}

// TestAgentFourPathsRecovery20Rounds drives all four terminal paths in a
// deterministic partition across 20 fresh agents and checks per-id exactly
// one notification every round.
func TestAgentFourPathsRecovery20Rounds(t *testing.T) {
	const rounds = 20
	const perPath = 100 // 400 transactions per round

	for round := range rounds {
		t.Run("round", func(t *testing.T) {
			rec := newEventRecorder()
			a := NewAgent(rec.handler())

			var responseIDs, stopIDs, timeoutIDs, closeIDs []transactionID
			register := func() transactionID {
				id := NewTransactionID()
				require.NoError(t, a.Start(id, time.Now().Add(time.Hour)))

				return id
			}
			for range perPath {
				responseIDs = append(responseIDs, register())
			}
			for range perPath {
				stopIDs = append(stopIDs, register())
			}
			for range perPath {
				id := NewTransactionID()
				require.NoError(t, a.Start(id, time.Now().Add(-time.Hour)))
				timeoutIDs = append(timeoutIDs, id)
			}
			for range perPath {
				closeIDs = append(closeIDs, register())
			}

			// Path 1: normal responses.
			for _, id := range responseIDs {
				require.NoError(t, a.Process(stunMessageFor(t, id, BindingSuccess)))
			}
			// Path 2: explicit stop.
			for _, id := range stopIDs {
				require.NoError(t, a.Stop(id))
			}
			// Path 3: batch timeout.
			require.NoError(t, a.Collect(time.Now()))
			// Path 4: shutdown drains the rest.
			require.NoError(t, a.Close())

			all := make([]transactionID, 0, 4*perPath)
			all = append(all, responseIDs...)
			all = append(all, stopIDs...)
			all = append(all, timeoutIDs...)
			all = append(all, closeIDs...)
			rec.assertExactlyOnce(t, all)
			assert.Equal(t, int64(4*perPath), rec.total.Load())

			for _, id := range responseIDs {
				assert.NoError(t, rec.errFor(id), "response path must carry nil error")
			}
			for _, id := range stopIDs {
				assert.ErrorIs(t, rec.errFor(id), ErrTransactionStopped)
			}
			for _, id := range timeoutIDs {
				assert.ErrorIs(t, rec.errFor(id), ErrTransactionTimeOut)
			}
			for _, id := range closeIDs {
				assert.ErrorIs(t, rec.errFor(id), ErrAgentClosed)
			}

			// Deterministic late events after the round must stay silent.
			for _, id := range all {
				_ = a.Process(stunMessageFor(t, id, BindingSuccess))
			}
			assert.Equal(t, int64(4*perPath), rec.total.Load(),
				"round %d: late events produced extra notifications", round)
		})
	}
}

// TestAgentReregisterSameIDAfterTerminal verifies that a transaction id can be
// registered again after its previous registration reached a terminal state
// (the Client retransmission loop re-registers the same STUN id after a
// timeout), while a second concurrently-active registration still conflicts.
// The exactly-once guarantee applies per registration, so the same id may be
// notified once per registration generation.
func TestAgentReregisterSameIDAfterTerminal(t *testing.T) {
	rec := newEventRecorder()
	a := NewAgent(rec.handler())
	id := NewTransactionID()

	require.NoError(t, a.Start(id, time.Now().Add(-time.Hour)))
	require.NoError(t, a.Collect(time.Now()))
	assert.ErrorIs(t, rec.errFor(id), ErrTransactionTimeOut)

	// New registration for the same id (a retransmission attempt).
	require.NoError(t, a.Start(id, time.Now().Add(time.Hour)))
	assert.ErrorIs(t, a.Start(id, time.Now().Add(time.Hour)), ErrTransactionExists)

	require.NoError(t, a.Process(stunMessageFor(t, id, BindingSuccess)))
	assert.Equal(t, 2, rec.count(id), "one timeout plus one response across two registrations")
	assert.Equal(t, int64(1), rec.messageEv.Load())

	require.NoError(t, a.Close())
	assert.Equal(t, int64(2), rec.total.Load(), "no registered transaction remains")
	assert.ErrorIs(t, a.Start(id, time.Now()), ErrAgentClosed)
}

// TestAgentCollectFullDrainActiveZero mirrors the budget shape where one
// reclaim pass drains the whole backlog: 5000 transactions are due at gcTime
// (3000 with earlier deadlines and 2000 with deadline exactly equal to
// gcTime). After Collect the active registry must be empty and every
// transaction must have one timeout notification.
func TestAgentCollectFullDrainActiveZero(t *testing.T) {
	const total = 5000
	const alreadyExpired = 3000

	rec := newEventRecorder()
	a := NewAgent(rec.handler())
	gc := time.Date(2026, time.December, 9, 12, 0, 0, 0, time.UTC)
	ids := make([]transactionID, 0, total)

	for i := range alreadyExpired {
		id := NewTransactionID()
		require.NoError(t, a.Start(id, gc.Add(-time.Duration(i+1)*time.Millisecond)))
		ids = append(ids, id)
	}
	for range total - alreadyExpired {
		id := NewTransactionID()
		require.NoError(t, a.Start(id, gc)) // deadline == gcTime: inclusive reap
		ids = append(ids, id)
	}

	require.NoError(t, a.Collect(gc))

	a.mux.Lock()
	active := len(a.transactions)
	a.mux.Unlock()
	assert.Equal(t, 0, active, "single reclaim must remove every due transaction")
	rec.assertExactlyOnce(t, ids)
	assert.Equal(t, int64(total), rec.total.Load())
	for _, id := range ids {
		assert.ErrorIs(t, rec.errFor(id), ErrTransactionTimeOut)
	}

	require.NoError(t, a.Close())
	assert.Equal(t, int64(total), rec.total.Load(), "Close must not re-notify drained transactions")
}

// TestAgentConcurrentCloseStorm ensures many simultaneous Close calls are
// safe: exactly one performs the shutdown and succeeds, the rest receive
// ErrAgentClosed, and every registered transaction is notified exactly once
// without a panic.
func TestAgentConcurrentCloseStorm(t *testing.T) {
	const (
		nTx    = 200
		nClose = 32
	)
	rec := newEventRecorder()
	a := NewAgent(rec.handler())
	ids := make([]transactionID, nTx)
	for i := range ids {
		ids[i] = NewTransactionID()
		require.NoError(t, a.Start(ids[i], time.Now().Add(time.Hour)))
	}

	barrier := make(chan struct{})
	var wg sync.WaitGroup
	var nilCloses, closedErrs atomic.Int64
	for range nClose {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			switch err := a.Close(); {
			case err == nil:
				nilCloses.Add(1)
			case errors.Is(err, ErrAgentClosed):
				closedErrs.Add(1)
			default:
				t.Errorf("unexpected Close error: %v", err)
			}
		}()
	}
	close(barrier)
	wg.Wait()

	assert.Equal(t, int64(1), nilCloses.Load())
	assert.Equal(t, int64(nClose-1), closedErrs.Load())
	rec.assertExactlyOnce(t, ids)
	assert.Equal(t, int64(nTx), rec.total.Load())
}
