package authsvc_test

import (
	"context"
	"sort"
	"sync"
	"testing"
	"time"
)

// latencyBudget documents the acceptance thresholds from the task.
const (
	p95BudgetSingle  = 300 * time.Millisecond
	p99BudgetConcurr = 800 * time.Millisecond
)

// TestLoginLatencyBudget measures single-user P95 and 20-concurrency P99 against
// the local simulated chain, asserting the acceptance latency budget (A6).
func TestLoginLatencyBudget(t *testing.T) {
	if testing.Short() {
		t.Skip("latency budget skipped in -short mode")
	}

	h := newHarness(t)
	userDN := "CN=frank,OU=users,DC=example,DC=com"
	h.dir.addUser("frank", userDN)
	h.dir.setGroups(userDN, groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))

	ctx := context.Background()

	// Warm up so the first login does not pay one-off allocation costs.
	if _, err := h.login(ctx, "frank"); err != nil {
		t.Fatalf("warmup login: %v", err)
	}

	const singleRuns = 100
	single := make([]time.Duration, singleRuns)
	for i := range singleRuns {
		start := time.Now()
		if _, err := h.login(ctx, "frank"); err != nil {
			t.Fatalf("login: %v", err)
		}
		single[i] = time.Since(start)
	}
	p95 := percentile(single, 95)
	if p95 > p95BudgetSingle {
		t.Fatalf("single-user P95 = %s, budget %s", p95, p95BudgetSingle)
	}
	t.Logf("single-user P95 = %s (budget %s)", p95, p95BudgetSingle)

	const concurrentRuns = 20
	for round := 0; round < 20; round++ {
		durations := make([]time.Duration, concurrentRuns)
		startBarrier := make(chan struct{})
		var wg sync.WaitGroup
		for i := range concurrentRuns {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-startBarrier
				start := time.Now()
				_, err := h.login(ctx, "frank")
				durations[idx] = time.Since(start)
				if err != nil {
					t.Errorf("concurrent login: %v", err)
				}
			}(i)
		}
		start := time.Now()
		close(startBarrier)
		wg.Wait()
		_ = time.Since(start)

		p99 := percentile(durations, 99)
		if p99 > p99BudgetConcurr {
			t.Fatalf("round %d 20-concurrency P99 = %s, budget %s", round, p99, p99BudgetConcurr)
		}
	}
	t.Logf("20-concurrency rounds completed within P99 budget %s", p99BudgetConcurr)
}

// BenchmarkLogin drives the full login path repeatedly and reports allocations,
// which back the resident-memory budget (A7) and latency figures (A6).
func BenchmarkLogin(b *testing.B) {
	h := newHarness(tB{b})
	userDN := "CN=grace,OU=users,DC=example,DC=com"
	h.dir.addUser("grace", userDN)
	h.dir.setGroups(userDN, groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))

	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := h.login(ctx, "grace"); err != nil {
			b.Fatalf("login: %v", err)
		}
	}
}

// tB adapts *testing.B to the minimal testingT surface the harness needs.
type tB struct{ *testing.B }

func (t tB) Fatalf(format string, args ...any) { t.B.Fatalf(format, args...) }

func percentile(samples []time.Duration, p float64) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	index := int(float64(len(sorted)-1) * p / 100)
	return sorted[index]
}
