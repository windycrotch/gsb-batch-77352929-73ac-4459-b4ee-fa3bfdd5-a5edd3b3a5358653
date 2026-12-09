// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
)

// BenchmarkPersonalOrganization_WarmReconcile measures the steady-state cost
// of a single reconciliation for a fully provisioned user under parallel
// triggers, using the in-memory fake client. The 200-user x3 burst shape and
// P95/P99 budgets are asserted by
// TestPersonalOrganization_Stress200UsersTripleTriggerMeetsBudgets.
//
// The benchmark name matches the verification probe
// `go test ./internal/controller/resourcemanager/... -bench BenchmarkPersonalOrganization`.
func BenchmarkPersonalOrganization_WarmReconcile(b *testing.B) {
	const userCount = 200
	s := porgScheme(b)
	objects := make([]client.Object, 0, userCount)
	names := make([]string, userCount)
	for i := 0; i < userCount; i++ {
		u := porgApprovedUser(i)
		objects = append(objects, u)
		names[i] = u.Name
	}
	r, _ := porgNewController(b, porgControllerOptions{scheme: s, objects: objects})

	// Pre-provision every user so the timed region measures the convergent
	// (idempotent fast path) reconciliation rather than first-time creates.
	for _, name := range names {
		if _, err := r.Reconcile(context.Background(), porgRequest(name)); err != nil {
			b.Fatalf("warmup reconcile %s: %v", name, err)
		}
	}

	ctx := context.Background()
	var counter uint64
	b.ResetTimer()
	b.SetParallelism(4)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			idx := atomic.AddUint64(&counter, 1) % uint64(userCount)
			if _, err := r.Reconcile(ctx, porgRequest(names[idx])); err != nil {
				b.Fatalf("reconcile %s: %v", names[idx], err)
			}
		}
	})
}

// BenchmarkPersonalOrganization_ColdBurst200x3 measures one complete
// 200-user, three-triggers-per-user provisioning burst against a fresh store
// per iteration. It reports the per-burst wall time; percentile budgets are
// enforced in the corresponding stress test.
func BenchmarkPersonalOrganization_ColdBurst200x3(b *testing.B) {
	const userCount = 200
	const triggersPerUser = 3
	for n := 0; n < b.N; n++ {
		b.StopTimer()
		s := porgScheme(b)
		objects := make([]client.Object, 0, userCount)
		for i := 0; i < userCount; i++ {
			objects = append(objects, porgApprovedUser(i))
		}
		r, _ := porgNewController(b, porgControllerOptions{scheme: s, objects: objects})
		b.StartTimer()
		latencies, failures := porgRunBurst(b, r, userCount, triggersPerUser, 16)
		b.StopTimer()
		if len(failures) != 0 {
			shown := failures
			if len(shown) > 3 {
				shown = shown[:3]
			}
			b.Fatalf("burst failures: %v", shown)
		}
		b.ReportMetric(float64(porgPercentile(latencies, 0.95).Microseconds())/1000.0, "p95-ms")
		b.ReportMetric(float64(porgPercentile(latencies, 0.99).Microseconds())/1000.0, "p99-ms")
		b.StartTimer()
	}
}
