// Command callbackdemo is the repeatable, dependency-free local acceptance
// sample for the payment-callback convergence contract. It constructs every
// required hazard scenario in-process with the same settlement kernel used
// by the payment and order services:
//
//   - duplicate callbacks (sequential and same-key concurrent storms);
//   - out-of-order callbacks (shuffled success/failure delivery);
//   - callback arriving before the order is visible (bounded wait-and-attach);
//   - terminal state rejecting a later conflicting callback (no rollback);
//   - order-service outage then recovery (backlog drained inside 30s,
//     exactly-once);
//   - the 200-callback / ~30%-duplicate concurrency budget (P95<=200ms,
//     P99<=500ms, heap increment <=64MB);
//   - pending-attach cap and TTL cleanup (no unbounded accumulation).
//
// Run:
//
//	go run ./cmd/callbackdemo -runs=3
//
// It exits non-zero if any hard boundary is violated, so it can be used as a
// repeatable acceptance gate (see scripts/run-callback-checks.sh).
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rasadov/EcommerceAPI/settlement"
)

const (
	p95Budget      = 200 * time.Millisecond
	p99Budget      = 500 * time.Millisecond
	memoryBudgetMB = 64.0
	recoverySLA    = 30 * time.Second
)

type check struct {
	name   string
	ok     bool
	detail string
}

type suite struct {
	checks []check
}

func (s *suite) pass(name, detail string) {
	s.checks = append(s.checks, check{name: name, ok: true, detail: detail})
}

func (s *suite) fail(name, detail string) {
	s.checks = append(s.checks, check{name: name, ok: false, detail: detail})
}

func (s *suite) require(cond bool, name, detail string) {
	if cond {
		s.pass(name, detail)
	} else {
		s.fail(name, detail)
	}
}

func fastOptions() []settlement.Option {
	return []settlement.Option{
		settlement.WithDispatcherTiming(5*time.Millisecond, 2*time.Millisecond, 25*time.Millisecond, 5*time.Millisecond),
	}
}

func newDemoIngress(orders *settlement.MemoryOrderStore, pusher settlement.OrderPusher, opts ...settlement.Option) *settlement.Ingress {
	all := append(fastOptions(), opts...)
	return settlement.NewIngress(settlement.NewMemoryRecordStore(), pusher, all...)
}

func cb(key string, orderID uint64, status settlement.Status) settlement.Callback {
	return settlement.Callback{
		Key:       key,
		OrderID:   orderID,
		PaymentID: key,
		Status:    status,
	}
}

// scenarioDuplicates proves A1: many repeats of one payment produce exactly
// one effective record/transition and every repeat returns the first result.
func scenarioDuplicates(ctx context.Context, s *suite) {
	orders := settlement.NewMemoryOrderStore()
	orders.PutOrder(1001, settlement.StatusPending)
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders))
	defer ing.Close()

	first, err := ing.Handle(ctx, cb("demo-pay-dup", 1001, settlement.StatusSuccess))
	if err != nil {
		s.fail("duplicates/first", err.Error())
		return
	}
	allSame := true
	for i := 0; i < 9; i++ {
		ack, err := ing.Handle(ctx, cb("demo-pay-dup", 1001, settlement.StatusSuccess))
		if err != nil || !ack.Duplicate || ack.Status != first.Status {
			allSame = false
		}
	}
	// Concurrent same-key storm.
	var eff, dup atomic.Int64
	var wg sync.WaitGroup
	barrier := make(chan struct{})
	for i := 0; i < 50; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-barrier
			ack, err := ing.Handle(ctx, cb("demo-pay-storm", 1002, settlement.StatusSuccess))
			if err == nil && ack.Effective {
				eff.Add(1)
			}
			if err == nil && ack.Duplicate {
				dup.Add(1)
			}
		}()
	}
	orders.PutOrder(1002, settlement.StatusPending)
	close(barrier)
	wg.Wait()

	if err := ing.WaitSettled(ctx, 5*time.Second); err != nil {
		s.fail("duplicates/settle", err.Error())
		return
	}
	recCount, _ := ing.Records().Count(ctx)
	st1, _ := orders.StatusOf(1001)
	st2, _ := orders.StatusOf(1002)
	s.require(allSame && first.Status == settlement.StatusSuccess,
		"A1 duplicate ack stability", "10 sequential repeats all return first status Success")
	s.require(eff.Load() == 1 && dup.Load() == 49,
		"A1 same-key concurrent coalescing", fmt.Sprintf("storm effective=%d duplicate=%d (want 1/49)", eff.Load(), dup.Load()))
	s.require(recCount == 2, "A1 exactly-once records", fmt.Sprintf("distinct records=%d (want 2)", recCount))
	s.require(orders.TotalTransitions() == 2 && st1 == settlement.StatusSuccess && st2 == settlement.StatusSuccess,
		"A1 one transition per order", fmt.Sprintf("transitions=%d statuses=%s/%s", orders.TotalTransitions(), st1, st2))
}

// scenarioOutOfOrder delivers a shuffled mix of successes and failures.
func scenarioOutOfOrder(ctx context.Context, s *suite) {
	orders := settlement.NewMemoryOrderStore()
	const n = 24
	for i := 0; i < n; i++ {
		orders.PutOrder(2000+uint64(i), settlement.StatusPending)
	}
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders))
	defer ing.Close()

	perm := []int{23, 0, 12, 7, 19, 3, 15, 1, 21, 9, 5, 17, 2, 14, 8, 20, 4, 11, 6, 18, 10, 16, 22, 13}
	failed := map[int]bool{3: true, 17: true, 22: true}
	for _, i := range perm {
		status := settlement.StatusSuccess
		if failed[i] {
			status = settlement.StatusFailed
		}
		if _, err := ing.Handle(ctx, cb(fmt.Sprintf("demo-ooo-%02d", i), 2000+uint64(i), status)); err != nil {
			s.fail("out-of-order/handle", err.Error())
			return
		}
	}
	// Repeat some after the shuffle.
	for _, i := range []int{0, 12, 23} {
		_, _ = ing.Handle(ctx, cb(fmt.Sprintf("demo-ooo-%02d", i), 2000+uint64(i), settlement.StatusSuccess))
	}
	if err := ing.WaitSettled(ctx, 5*time.Second); err != nil {
		s.fail("out-of-order/settle", err.Error())
		return
	}
	ok := true
	for i := 0; i < n; i++ {
		want := settlement.StatusSuccess
		if failed[i] {
			want = settlement.StatusFailed
		}
		st, _ := orders.StatusOf(2000 + uint64(i))
		if st != want || orders.TransitionCount(2000+uint64(i)) != 1 {
			ok = false
		}
	}
	recCount, _ := ing.Records().Count(ctx)
	s.require(ok, "out-of-order convergence", fmt.Sprintf("%d shuffled callbacks converged to correct terminal states", n))
	s.require(recCount == n && orders.TotalTransitions() == n,
		"out-of-order exactly-once", fmt.Sprintf("records=%d transitions=%d", recCount, orders.TotalTransitions()))
}

// scenarioEarlyCallback proves wait-and-attach instead of drop (A2).
func scenarioEarlyCallback(ctx context.Context, s *suite) {
	orders := settlement.NewMemoryOrderStore()
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders),
		settlement.WithPendingBounds(64, 10*time.Minute))
	defer ing.Close()

	if _, err := ing.Handle(ctx, cb("demo-early-1", 3001, settlement.StatusSuccess)); err != nil {
		s.fail("early/handle", err.Error())
		return
	}
	deadline := time.Now().Add(2 * time.Second)
	for ing.Pending().Len() != 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	parked := ing.Pending().Len() == 1

	orders.PutOrder(3001, settlement.StatusPending)
	start := time.Now()
	err := ing.WaitSettled(ctx, 5*time.Second)
	attach := time.Since(start)
	if err != nil {
		s.fail("early/settle", err.Error())
		return
	}
	st, _ := orders.StatusOf(3001)
	s.require(parked, "A2 callback parked while order invisible", "pending registry held the early notification")
	s.require(st == settlement.StatusSuccess && orders.TransitionCount(3001) == 1,
		"A2 attached within window", fmt.Sprintf("order converged to %s %s after visibility (attach=%s)", st, "Success", attach.Round(time.Millisecond)))
}

// scenarioTerminalLock proves A3: once terminal, no later callback moves it.
func scenarioTerminalLock(ctx context.Context, s *suite) {
	orders := settlement.NewMemoryOrderStore()
	orders.PutOrder(4001, settlement.StatusPending)
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders))
	defer ing.Close()

	first, err := ing.Handle(ctx, cb("demo-term-1", 4001, settlement.StatusSuccess))
	if err != nil {
		s.fail("terminal/first", err.Error())
		return
	}
	if err := ing.WaitSettled(ctx, 3*time.Second); err != nil {
		s.fail("terminal/settle", err.Error())
		return
	}
	late, err := ing.Handle(ctx, cb("demo-term-1", 4001, settlement.StatusFailed))
	if err != nil {
		s.fail("terminal/late", err.Error())
		return
	}
	res, err := orders.ApplyStatus(ctx, 4001, settlement.StatusFailed)
	if err != nil {
		s.fail("terminal/guard", err.Error())
		return
	}
	st, _ := orders.StatusOf(4001)
	s.require(first.Status == settlement.StatusSuccess && late.Status == settlement.StatusSuccess && late.Conflict,
		"A3 conflicting repeat returns first result", fmt.Sprintf("first=%s late_status=%s conflict=%v", first.Status, late.Status, late.Conflict))
	s.require(st == settlement.StatusSuccess && res.Outcome == settlement.ApplyTerminalLocked && orders.TransitionCount(4001) == 1,
		"A3 terminal immutability", fmt.Sprintf("order=%s guard=%s transitions=%d", st, res.Outcome, orders.TransitionCount(4001)))
}

// scenarioRecovery proves A4: outage backlog drains within 30s exactly once.
func scenarioRecovery(ctx context.Context, s *suite) {
	const backlog = 120
	const dupes = 36
	orders := settlement.NewMemoryOrderStore()
	for i := 0; i < backlog; i++ {
		orders.PutOrder(90000+uint64(i), settlement.StatusPending)
	}
	flaky := settlement.NewFlakyOrderPusher(settlement.NewMemoryOrderPusher(orders))
	flaky.SetDown(true)
	ing := newDemoIngress(orders, flaky)
	defer ing.Close()

	for i := 0; i < backlog; i++ {
		if _, err := ing.Handle(ctx, cb(fmt.Sprintf("demo-rec-%03d", i), 90000+uint64(i), settlement.StatusSuccess)); err != nil {
			s.fail("recovery/enqueue", err.Error())
			return
		}
	}
	for i := 0; i < dupes; i++ {
		idx := i % backlog
		ack, err := ing.Handle(ctx, cb(fmt.Sprintf("demo-rec-%03d", idx), 90000+uint64(idx), settlement.StatusSuccess))
		if err != nil || !ack.Duplicate {
			s.fail("recovery/duplicate", fmt.Sprintf("duplicate not coalesced: %+v %v", ack, err))
			return
		}
	}
	time.Sleep(400 * time.Millisecond)
	attempts := flaky.Calls()

	recoverAt := time.Now()
	flaky.Recover()
	if err := ing.WaitSettled(ctx, recoverySLA); err != nil {
		s.fail("A4 recovery drain", err.Error())
		return
	}
	elapsed := time.Since(recoverAt)
	count, _ := ing.Records().Count(ctx)
	allTerminal := true
	for i := 0; i < backlog; i++ {
		st, _ := orders.StatusOf(90000 + uint64(i))
		if st != settlement.StatusSuccess || orders.TransitionCount(90000+uint64(i)) != 1 {
			allTerminal = false
		}
	}
	s.require(elapsed <= recoverySLA, "A4 backlog catch-up <=30s",
		fmt.Sprintf("drain=%s (SLA 30s), outage retry attempts=%d", elapsed.Round(time.Millisecond), attempts))
	s.require(count == backlog && orders.TotalTransitions() == backlog && allTerminal,
		"A4 exactly-once after recovery", fmt.Sprintf("records=%d transitions=%d allTerminal=%v", count, orders.TotalTransitions(), allTerminal))

	// Redelivery after recovery.
	for i := 0; i < backlog; i++ {
		ack, err := ing.Handle(ctx, cb(fmt.Sprintf("demo-rec-%03d", i), 90000+uint64(i), settlement.StatusSuccess))
		if err != nil || !ack.Duplicate {
			s.fail("recovery/post-redeliver", "post-recovery redelivery not idempotent")
			return
		}
	}
	time.Sleep(50 * time.Millisecond)
	count2, _ := ing.Records().Count(ctx)
	s.require(count2 == backlog && orders.TotalTransitions() == backlog,
		"A4 no duplicate 落账 on redelivery", fmt.Sprintf("records=%d transitions=%d", count2, orders.TotalTransitions()))
}

// scenarioBudget runs the canonical 200-callback / 30%-duplicate burst and
// checks the latency and memory budgets (A5/A6).
func scenarioBudget(ctx context.Context, s *suite) {
	const n = 200
	const distinct = 140 // 60 repeats = 30%
	orders := settlement.NewMemoryOrderStore()
	for i := 0; i < distinct; i++ {
		orders.PutOrder(7000+uint64(i), settlement.StatusPending)
	}
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders),
		settlement.WithDispatcherTiming(2*time.Millisecond, time.Millisecond, 10*time.Millisecond, 2*time.Millisecond))
	defer ing.Close()

	var before runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	lats := make([]time.Duration, n)
	var errs atomic.Int64
	barrier := make(chan struct{})
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-barrier
			idx := i % distinct
			t0 := time.Now()
			_, err := ing.Handle(ctx, cb(fmt.Sprintf("demo-budget-%03d", idx), 7000+uint64(idx), settlement.StatusSuccess))
			lats[i] = time.Since(t0)
			if err != nil {
				errs.Add(1)
			}
		}(i)
	}
	close(barrier)
	wg.Wait()
	if errs.Load() != 0 {
		s.fail("A5 budget burst", fmt.Sprintf("%d handler errors", errs.Load()))
		return
	}
	if err := ing.WaitSettled(ctx, 10*time.Second); err != nil {
		s.fail("A5 budget settle", err.Error())
		return
	}
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	heapDelta := float64(after.HeapAlloc-before.HeapAlloc) / (1024 * 1024)

	p95 := settlement.PercentileDuration(lats, 95)
	p99 := settlement.PercentileDuration(lats, 99)
	p50 := settlement.PercentileDuration(lats, 50)
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	maxLat := lats[len(lats)-1]
	fmt.Printf("CALLBACK_BUDGET n=%d duplicates=%d p50=%s p95=%s(limit=%s) p99=%s(limit=%s) max=%s heap_delta=%.2fMB(limit=%.0fMB)\n",
		n, n-distinct, p50.Round(time.Microsecond), p95.Round(time.Microsecond), p95Budget,
		p99.Round(time.Microsecond), p99Budget, maxLat.Round(time.Microsecond), heapDelta, memoryBudgetMB)
	s.require(p95 <= p95Budget, "A5 P95 <= 200ms", fmt.Sprintf("P95=%s", p95.Round(time.Microsecond)))
	s.require(p99 <= p99Budget, "A5 P99 <= 500ms", fmt.Sprintf("P99=%s", p99.Round(time.Microsecond)))
	s.require(heapDelta <= memoryBudgetMB, "A6 heap increment <= 64MB", fmt.Sprintf("heap_delta=%.2fMB", heapDelta))
	s.require(orders.TotalTransitions() == distinct, "A5 burst exactly-once", fmt.Sprintf("transitions=%d", orders.TotalTransitions()))
}

// scenarioPendingBounds proves A7: cap and expiry cleanup.
func scenarioPendingBounds(ctx context.Context, s *suite) {
	reg := settlement.NewPendingRegistry(settlement.PendingConfig{MaxEntries: 8, TTL: 120 * time.Millisecond})
	evicted := 0
	maxLen := 0
	for i := 0; i < 24; i++ {
		_, ev := reg.Add(cb(fmt.Sprintf("demo-cap-%02d", i), uint64(9600+i), settlement.StatusSuccess))
		evicted += len(ev)
		if reg.Len() > maxLen {
			maxLen = reg.Len()
		}
	}
	capOK := maxLen <= 8 && evicted == 16
	time.Sleep(180 * time.Millisecond)
	expired := reg.Expire()
	cleanOK := reg.Len() == 0 && len(expired) == 8 // 8 survivors expired; 16 were evicted
	s.require(capOK, "A7 pending cap enforced", fmt.Sprintf("max_len=%d cap=8 evicted=%d (want 16)", maxLen, evicted))
	s.require(cleanOK, "A7 TTL expiry cleanup", fmt.Sprintf("expired_now=%d remaining=%d", len(expired), reg.Len()))

	// Ingress-level flood with short TTL: everything is accounted and removed.
	orders := settlement.NewMemoryOrderStore()
	ing := newDemoIngress(orders, settlement.NewMemoryOrderPusher(orders),
		settlement.WithPendingBounds(4, 80*time.Millisecond))
	defer ing.Close()
	for i := 0; i < 20; i++ {
		_, _ = ing.Handle(ctx, cb(fmt.Sprintf("demo-flood-%02d", i), uint64(9700+i), settlement.StatusSuccess))
	}
	if err := ing.WaitSettled(ctx, 5*time.Second); err != nil {
		s.fail("A7 flood settle", err.Error())
		return
	}
	deadline := time.Now().Add(2 * time.Second)
	for ing.Pending().Len() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	m := ing.Metrics()
	s.require(ing.Pending().Len() == 0 && m.PendingEvicted+m.PendingExpired == 20 && m.DeadLettered == 20,
		"A7 flood fully bounded and cleaned",
		fmt.Sprintf("pending=%d evicted=%d expired=%d dead=%d", ing.Pending().Len(), m.PendingEvicted, m.PendingExpired, m.DeadLettered))
}

func runOnce(ctx context.Context, run int) *suite {
	fmt.Printf("\n================ callback convergence sample run %d ================\n", run)
	s := &suite{}
	scenarioDuplicates(ctx, s)
	scenarioOutOfOrder(ctx, s)
	scenarioEarlyCallback(ctx, s)
	scenarioTerminalLock(ctx, s)
	scenarioRecovery(ctx, s)
	scenarioBudget(ctx, s)
	scenarioPendingBounds(ctx, s)

	failed := 0
	for _, c := range s.checks {
		mark := "PASS"
		if !c.ok {
			mark = "FAIL"
			failed++
		}
		fmt.Printf("[%s] %-42s %s\n", mark, c.name, c.detail)
	}
	fmt.Printf("---- run %d: %d checks, %d failed ----\n", run, len(s.checks), failed)
	return s
}

func main() {
	runs := flag.Int("runs", 3, "number of times to repeat the full scenario suite")
	flag.Parse()

	ctx := context.Background()
	totalFailed := 0
	totalChecks := 0
	start := time.Now()
	for r := 1; r <= *runs; r++ {
		s := runOnce(ctx, r)
		for _, c := range s.checks {
			totalChecks++
			if !c.ok {
				totalFailed++
			}
		}
	}

	fmt.Printf("\n================ SUMMARY ================\n")
	fmt.Printf("runs=%d checks=%d failures=%d wall=%s\n", *runs, totalChecks, totalFailed, time.Since(start).Round(time.Millisecond))
	if totalFailed > 0 {
		fmt.Println("CALLBACK_SAMPLE_RESULT=FAIL")
		os.Exit(1)
	}
	fmt.Println("CALLBACK_SAMPLE_RESULT=PASS")
}
