package jobs

import (
	"sort"
	"testing"
	"time"

	"github.com/gogrlx/grlx/v2/internal/cook"
)

// percentile returns the p-th percentile of the sorted durations.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	return sorted[idx]
}

// Benchmark-style capacity test expressed as an assertion: with 5000 historical
// jobs already in the store, cancel bookkeeping and list queries must stay well
// under the acceptance budget (P95 <= 200ms, P99 <= 500ms) and must not scale
// linearly with the history size.
func TestStore_PerformanceWithLargeHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("capacity test skipped in short mode")
	}
	const history = 5000
	dir := t.TempDir()
	store := NewStoreWithDir(dir)

	now := time.Now()
	for i := range history {
		jid := "hist-" + itoaPad(i)
		writeJobFile(t, dir, "sprout-cap", jid, []cook.StepCompletion{
			makeStep("s1", cook.StepCompleted, now.Add(time.Duration(i)*time.Millisecond), time.Millisecond),
		})
	}
	// Add one running job that we will cancel during the timed window.
	writeJobFile(t, dir, "sprout-cap", "jid-running-target", runningJobSteps())

	// Force index build once and measure its cost separately (startup cost).
	indexStart := time.Now()
	if err := store.ensureIndex(); err != nil {
		t.Fatalf("ensureIndex: %v", err)
	}
	t.Logf("initial index build over %d jobs took %v", history, time.Since(indexStart))

	// --- List query latency, 200 samples ---
	const listSamples = 200
	listTimes := make([]time.Duration, 0, listSamples)
	for range listSamples {
		start := time.Now()
		summaries, err := store.ListAllJobs(50)
		if err != nil {
			t.Fatalf("ListAllJobs: %v", err)
		}
		if len(summaries) != 50 {
			t.Fatalf("expected 50 limited summaries, got %d", len(summaries))
		}
		listTimes = append(listTimes, time.Since(start))
	}
	sort.Slice(listTimes, func(i, j int) bool { return listTimes[i] < listTimes[j] })
	p95 := percentile(listTimes, 0.95)
	p99 := percentile(listTimes, 0.99)
	t.Logf("ListAllJobs P50=%v P95=%v P99=%v max=%v",
		percentile(listTimes, 0.5), p95, p99, listTimes[len(listTimes)-1])
	if p95 > 200*time.Millisecond {
		t.Errorf("list P95 = %v, want <= 200ms", p95)
	}
	if p99 > 500*time.Millisecond {
		t.Errorf("list P99 = %v, want <= 500ms", p99)
	}

	// --- Cancel (status lookup + mark) latency, 200 samples ---
	// Mark the same running job repeatedly: only the first applies, the rest are
	// O(1) index lookups, exercising the steady-state cancel path without disk
	// growth.
	cancelTimes := make([]time.Duration, 0, listSamples)
	for range listSamples {
		start := time.Now()
		if _, _, err := store.MarkCancelled("jid-running-target"); err != nil {
			t.Fatalf("MarkCancelled: %v", err)
		}
		cancelTimes = append(cancelTimes, time.Since(start))
	}
	sort.Slice(cancelTimes, func(i, j int) bool { return cancelTimes[i] < cancelTimes[j] })
	cP95 := percentile(cancelTimes, 0.95)
	cP99 := percentile(cancelTimes, 0.99)
	t.Logf("MarkCancelled P50=%v P95=%v P99=%v max=%v",
		percentile(cancelTimes, 0.5), cP95, cP99, cancelTimes[len(cancelTimes)-1])
	if cP95 > 200*time.Millisecond {
		t.Errorf("cancel P95 = %v, want <= 200ms", cP95)
	}
	if cP99 > 500*time.Millisecond {
		t.Errorf("cancel P99 = %v, want <= 500ms", cP99)
	}

	// --- FindJob must be O(1) in history size ---
	findStart := time.Now()
	if _, err := store.FindJob("hist-" + itoaPad(history-1)); err != nil {
		t.Fatalf("FindJob: %v", err)
	}
	findDur := time.Since(findStart)
	t.Logf("FindJob among %d records took %v", history, findDur)
	if findDur > 100*time.Millisecond {
		t.Errorf("FindJob took %v; expected constant-time index lookup", findDur)
	}
}

// TestStore_CancelCostIndependentOfHistory directly compares cancel latency at
// two history sizes to demonstrate it does not grow with the number of records.
func TestStore_CancelCostIndependentOfHistory(t *testing.T) {
	if testing.Short() {
		t.Skip("capacity test skipped in short mode")
	}
	measure := func(n int) time.Duration {
		dir := t.TempDir()
		store := NewStoreWithDir(dir)
		now := time.Now()
		for i := range n {
			writeJobFile(t, dir, "sprout-h", "h-"+itoaPad(i), []cook.StepCompletion{
				makeStep("s1", cook.StepCompleted, now, time.Millisecond),
			})
		}
		writeJobFile(t, dir, "sprout-h", "target", runningJobSteps())
		if err := store.ensureIndex(); err != nil {
			t.Fatalf("ensureIndex: %v", err)
		}
		// Warm up.
		store.MarkCancelled("target")
		const samples = 50
		var total time.Duration
		for range samples {
			start := time.Now()
			store.MarkCancelled("target")
			total += time.Since(start)
		}
		return total / samples
	}

	small := measure(100)
	large := measure(5000)
	t.Logf("avg cancel lookup: small-history=%v large-history=%v", small, large)
	// Allow generous headroom for CI noise; the key assertion is no linear
	// blow-up (50x records must not mean anywhere near 50x latency).
	if large > small*10 && large > 20*time.Millisecond {
		t.Errorf("cancel latency scales with history: small=%v large=%v", small, large)
	}
}

// itoaPad renders i as a zero-padded 5-char label for stable unique JIDs.
func itoaPad(i int) string {
	const width = 5
	var buf [width]byte
	for p := width - 1; p >= 0; p-- {
		buf[p] = byte('0' + i%10)
		i /= 10
	}
	return string(buf[:])
}
