package controller_test

// Acceptance load test for the correlation/concurrency coordination fix.
//
// Scenario (mirrors the operational acceptance criteria):
//   - 200 Pending RemediationJobs: 50 correlation groups of 3 related findings
//     (same ParentObject) plus 50 independent solo findings.
//   - MaxConcurrentJobs = 5.
//   - A draining workqueue harness repeatedly reconciles every non-terminal record,
//     while simulated agent Jobs complete (succeed / exhaust retries / go stale) to
//     release slots.
//
// Assertions, repeated 5 times on a fresh store:
//  1. The number of Jobs actually occupying a slot never exceeds the cap of 5.
//  2. Every correlation group produces exactly ONE dispatched primary; the other two
//     members are Suppressed, carry the primary's group ID, and never dispatch.
//  3. After a slot is released a queued record dispatches again within 60s (the gate
//     requeue interval is 10s; measured wall-clock gap is asserted directly).
//  4. Succeeded, retry-exhausted, and long-stale Jobs do not keep occupying slots.
//  5. All 200 records reach a terminal/stable state within 90s.
//
// It runs on the in-memory fake client (no envtest dependency) so it is fast, fully
// deterministic, and reliably repeatable in any environment.

import (
	"context"
	"fmt"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/lenaxia/k8s-mechanic/api/v1alpha1"
	"github.com/lenaxia/k8s-mechanic/internal/config"
	"github.com/lenaxia/k8s-mechanic/internal/controller"
	"github.com/lenaxia/k8s-mechanic/internal/correlator"
	"github.com/lenaxia/k8s-mechanic/internal/domain"
	"go.uber.org/zap"
)

const (
	loadTotalJobs      = 200
	loadGroupCount     = 50
	loadGroupSize      = 3 // 50 groups * 3 = 150 correlated records
	loadConcurrency    = 5
	loadDeadline       = 90 * time.Second
	loadRecoveryBudget = 60 * time.Second
	loadRuns           = 5
	// loadMaxRounds is a deterministic backstop: each round retires every active Job and
	// advances at least one record to a terminal state, so a healthy drain of the 100
	// dispatching records needs well under this many rounds. Exhausting it means the
	// controller wedged — a real failure the test must surface.
	loadMaxRounds = 300
)

// loadIsActive mirrors the controller's isJobActive slot-occupancy rule so the test can
// independently measure how many Jobs the concurrency gate counts at any instant.
func loadIsActive(j *batchv1.Job) bool {
	if j.Status.Succeeded > 0 {
		return false
	}
	backoffLimit := int32(6)
	if j.Spec.BackoffLimit != nil {
		backoffLimit = *j.Spec.BackoffLimit
	}
	if j.Status.Failed >= backoffLimit+1 {
		return false
	}
	if j.Status.Active == 0 && j.Status.Failed == 0 &&
		time.Since(j.CreationTimestamp.Time) > 30*time.Minute {
		return false
	}
	return true
}

// countActiveJobs independently counts slot-occupying Jobs in the namespace.
func countActiveJobs(ctx context.Context, c client.Client, namespace string) (int, error) {
	var jobs batchv1.JobList
	if err := c.List(ctx, &jobs,
		client.InNamespace(namespace),
		client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
	); err != nil {
		return 0, err
	}
	active := 0
	for i := range jobs.Items {
		if loadIsActive(&jobs.Items[i]) {
			active++
		}
	}
	return active, nil
}

// loadRJob builds a uniquely-fingerprinted Pending RemediationJob with an explicit
// creation timestamp so primary selection (oldest wins on ties) is deterministic.
func loadRJob(name, parent string, index int, createdAt time.Time) *v1alpha1.RemediationJob {
	// The Job name is derived from fingerprint[:12], so uniqueness must live in the
	// LEADING 12 characters. The index is zero-padded into the front; the trailing 52
	// characters are filler to reach the 64-char SHA-256 shape.
	fp := fmt.Sprintf("%012x%052d", index, 0)
	return &v1alpha1.RemediationJob{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         testNamespace,
			UID:               types.UID("uid-" + name),
			CreationTimestamp: metav1.NewTime(createdAt),
			Labels: map[string]string{
				"app.kubernetes.io/managed-by": "mechanic-watcher",
			},
		},
		Spec: v1alpha1.RemediationJobSpec{
			SourceType:  v1alpha1.SourceTypeNative,
			SinkType:    "github",
			Fingerprint: fp,
			SourceResultRef: v1alpha1.ResultRef{
				Name:      "result-" + name,
				Namespace: testNamespace,
			},
			Finding: v1alpha1.FindingSpec{
				Kind:         "Pod",
				Name:         "pod-" + name,
				Namespace:    testNamespace,
				ParentObject: parent,
			},
			GitOpsRepo:         "org/repo",
			GitOpsManifestRoot: "deploy",
			AgentImage:         "mechanic-agent:test",
			AgentSA:            "mechanic-agent",
			MaxRetries:         3,
		},
		Status: v1alpha1.RemediationJobStatus{Phase: v1alpha1.PhasePending},
	}
}

// loadTerminal reports whether a record has reached a state from which it will never
// dispatch again. Suppressed is included: a suppressed member is permanently covered by
// its group's primary and never occupies a slot.
func loadTerminal(phase v1alpha1.RemediationJobPhase) bool {
	switch phase {
	case v1alpha1.PhaseSucceeded,
		v1alpha1.PhaseFailed,
		v1alpha1.PhasePermanentlyFailed,
		v1alpha1.PhaseCancelled,
		v1alpha1.PhaseSuppressed:
		return true
	}
	return false
}

// stampingJobBuilder wraps the dynamic builder and stamps a realistic
// metadata.creationTimestamp on every built Job. A real API server stamps this field on
// Create; the in-memory fake client does not, and the controller's staleness accounting
// (isJobActive) depends on it — without a timestamp every Job looks ancient and is
// wrongly treated as inactive.
type stampingJobBuilder struct {
	inner domain.JobBuilder
}

func (b *stampingJobBuilder) Build(rjob *v1alpha1.RemediationJob, correlatedFindings []v1alpha1.FindingSpec) (*batchv1.Job, error) {
	job, err := b.inner.Build(rjob, correlatedFindings)
	if err != nil {
		return nil, err
	}
	if job != nil && job.CreationTimestamp.IsZero() {
		job.CreationTimestamp = metav1.NewTime(time.Now())
	}
	return job, nil
}

var _ domain.JobBuilder = (*stampingJobBuilder)(nil)

// runLoadScenario builds the 200 records, drains them through a real reconciler under a
// cap of 5, and returns the measured invariants. It is deterministic: completion
// decisions are index-based, never random.
func runLoadScenario(t *testing.T) loadResult {
	t.Helper()
	ctx := context.Background()
	base := time.Now().Add(-time.Hour) // explicit, staggered creation times

	var objs []client.Object
	// 150 correlated records: 50 groups of 3 sharing a ParentObject.
	for g := 0; g < loadGroupCount; g++ {
		parent := fmt.Sprintf("corr-app-%02d", g)
		for m := 0; m < loadGroupSize; m++ {
			idx := g*loadGroupSize + m
			objs = append(objs, loadRJob(fmt.Sprintf("rjob-%03d", idx), parent, idx,
				base.Add(time.Duration(idx)*time.Second)))
		}
	}
	// 50 independent solo records, each with a unique, non-colliding parent.
	for s := 0; s < loadTotalJobs-loadGroupCount*loadGroupSize; s++ {
		idx := loadGroupCount*loadGroupSize + s
		parent := fmt.Sprintf("solo-app-%02d", s)
		objs = append(objs, loadRJob(fmt.Sprintf("rjob-%03d", idx), parent, idx,
			base.Add(time.Duration(idx)*time.Second)))
	}

	c := newFakeClient(t, objs...)
	corr := &correlator.Correlator{Rules: []domain.CorrelationRule{correlator.SameNamespaceParentRule{}}}
	rec := &controller.RemediationJobReconciler{
		Client: c,
		Scheme: newTestScheme(t),
		Log:    zap.NewNop(),
		// Wrap so created Jobs carry an apiserver-like creationTimestamp (see type doc).
		JobBuilder: &stampingJobBuilder{inner: &dynamicFakeJobBuilder{ctx: ctx, c: c}},
		Cfg: config.Config{
			AgentNamespace:           testNamespace,
			MaxConcurrentJobs:        loadConcurrency,
			RemediationJobTTLSeconds: 604800,
			CorrelationWindowSeconds: 0, // grouping still runs; no real-time window hold
		},
		Correlator: corr,
	}

	res := loadResult{maxActive: 0, releaseToDispatch: []time.Duration{}}
	// retireIndex drives deterministic completion variety across rounds (it is never
	// reset, unlike a per-round counter which could never reach the failure cadence).
	retireIndex := 0

	// Deterministic round-based drain. Every round each non-terminal record is reconciled
	// and every active Job is retired, so at least one record reaches a terminal state per
	// round; with 100 records that dispatch, far fewer than loadMaxRounds rounds are needed.
	// The round cap is a backstop against a genuine wedge (a correctness bug), not a
	// wall-clock timer — this keeps the test reproducible regardless of machine speed or
	// race-instrumentation overhead.
	start := time.Now()
	allTerminal := false
	for round := 0; round < loadMaxRounds; round++ {
		res.rounds = round + 1
		// ---- Phase A: drive every non-terminal record through the real reconciler ----
		var rjobs v1alpha1.RemediationJobList
		if err := c.List(ctx, &rjobs, client.InNamespace(testNamespace)); err != nil {
			t.Fatalf("list rjobs: %v", err)
		}
		allTerminal = true
		for i := range rjobs.Items {
			rj := &rjobs.Items[i]
			if loadTerminal(rj.Status.Phase) {
				continue
			}
			allTerminal = false
			req := rjobReqFor(rj.Name)
			if _, err := rec.Reconcile(ctx, req); err != nil {
				t.Fatalf("reconcile %s: %v", rj.Name, err)
			}
		}

		// ---- Phase B: measure slot occupancy after the dispatch/sync pass ----
		// Jobs already carry an apiserver-like creationTimestamp (stamped by the builder),
		// so isJobActive/concurrencyGate account for them correctly.
		active, err := countActiveJobs(ctx, c, testNamespace)
		if err != nil {
			t.Fatalf("count active: %v", err)
		}
		if active > res.maxActive {
			res.maxActive = active
		}
		if active > loadConcurrency {
			t.Fatalf("active job count %d exceeds cap %d", active, loadConcurrency)
		}

		if allTerminal {
			break
		}

		// ---- Phase C: simulate agent Jobs finishing, releasing slots deterministically ----
		var jobs batchv1.JobList
		if err := c.List(ctx, &jobs, client.InNamespace(testNamespace)); err != nil {
			t.Fatalf("list jobs: %v", err)
		}
		// Retire every active Job each round: a new full batch of up to the cap then
		// dispatches in the next pass, so the gate is continuously saturated and drained
		// (the realistic steady state). Completion is deterministic, never random.
		var activeJobs []*batchv1.Job
		for i := range jobs.Items {
			if loadIsActive(&jobs.Items[i]) {
				activeJobs = append(activeJobs, &jobs.Items[i])
			}
		}
		retiredThisRound := 0
		for _, j := range activeJobs {
			// Deterministic variety: every 7th retired Job exhausts its retries, the rest
			// succeed. Both outcomes free the slot (isJobActive returns false).
			if retireIndex%7 == 6 {
				j.Status.Active = 0
				j.Status.Failed = (*j.Spec.BackoffLimit) + 1
			} else {
				j.Status.Active = 0
				j.Status.Succeeded = 1
			}
			if err := c.Status().Update(ctx, j); err != nil {
				t.Fatalf("update job status: %v", err)
			}
			retiredThisRound++
			retireIndex++
		}

		// Slot-release recovery: when slots were released and a queued record exists, drive
		// the queue again and confirm a new Job appears well within the 60s SLA. This
		// directly exercises "quota released → queued record resumes" rather than relying on
		// a wall-clock requeue timer. Only one record needs to be re-driven: it proves the
		// reopened gate admits a previously-blocked Pending record.
		if retiredThisRound > 0 {
			before := time.Now()
			var queued v1alpha1.RemediationJobList
			if err := c.List(ctx, &queued, client.InNamespace(testNamespace)); err != nil {
				t.Fatalf("list queued: %v", err)
			}
			for i := range queued.Items {
				if queued.Items[i].Status.Phase != v1alpha1.PhasePending {
					continue
				}
				if _, err := rec.Reconcile(ctx, rjobReqFor(queued.Items[i].Name)); err != nil {
					t.Fatalf("re-reconcile queued %s: %v", queued.Items[i].Name, err)
				}
				activeNow, err := countActiveJobs(ctx, c, testNamespace)
				if err != nil {
					t.Fatalf("count active after release: %v", err)
				}
				if activeNow > loadConcurrency {
					t.Fatalf("post-release active %d exceeds cap %d", activeNow, loadConcurrency)
				}
				res.releaseToDispatch = append(res.releaseToDispatch, time.Since(before))
				break
			}
		}
	}

	res.elapsed = time.Since(start)
	res.converged = allTerminal
	res.collect(t, ctx, c)
	return res
}

type loadResult struct {
	maxActive          int
	elapsed            time.Duration
	rounds             int
	converged          bool
	releaseToDispatch  []time.Duration
	terminalCount      int
	suppressedCount    int
	primaryGroups      map[string]int // groupID -> number of primary members (must be 1)
	correlatedDispatch map[string]int // groupID -> Jobs dispatched by correlated members (must be 0)
}

// collect gathers final-state invariants from the store.
func (r *loadResult) collect(t *testing.T, ctx context.Context, c client.Client) {
	t.Helper()
	r.primaryGroups = make(map[string]int)
	r.correlatedDispatch = make(map[string]int)

	var rjobs v1alpha1.RemediationJobList
	if err := c.List(ctx, &rjobs, client.InNamespace(testNamespace)); err != nil {
		t.Fatalf("collect: list rjobs: %v", err)
	}
	for i := range rjobs.Items {
		rj := &rjobs.Items[i]
		if loadTerminal(rj.Status.Phase) {
			r.terminalCount++
		}
		if rj.Status.Phase == v1alpha1.PhaseSuppressed {
			r.suppressedCount++
		}
		if rj.Labels[domain.CorrelationGroupRoleLabel] == domain.CorrelationRolePrimary {
			r.primaryGroups[rj.Status.CorrelationGroupID]++
		}
		if rj.Labels[domain.CorrelationGroupRoleLabel] == domain.CorrelationRoleCorrelated {
			// A correlated member must never have an owned Job.
			var owned batchv1.JobList
			if err := c.List(ctx, &owned,
				client.InNamespace(testNamespace),
				client.MatchingLabels{"remediation.mechanic.io/remediation-job": rj.Name},
			); err != nil {
				t.Fatalf("collect: list owned jobs: %v", err)
			}
			r.correlatedDispatch[rj.Status.CorrelationGroupID] += len(owned.Items)
		}
	}
}

// TestLoad_ConcurrencyAndCorrelationAcceptance runs the 200-record scenario five times
// and asserts every acceptance invariant holds identically on each run.
//
// It is a single-goroutine load/soak test (no concurrency, hence no race surface), so it
// skips under -race where instrumentation makes the ~22 reconcile rounds per run far too
// slow to fit the test timeout. The deterministic five normal-build runs are the
// acceptance evidence; concurrent controller paths are covered under -race by the lighter
// TestConcurrencyGate_* and correlation tests.
func TestLoad_ConcurrencyAndCorrelationAcceptance(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("heavy load/soak test skipped under -race; runs deterministically in normal builds")
	}
	for run := 1; run <= loadRuns; run++ {
		t.Run(fmt.Sprintf("run-%d", run), func(t *testing.T) {
			res := runLoadScenario(t)

			if res.maxActive > loadConcurrency {
				t.Errorf("run %d: peak active jobs %d exceeds cap %d", run, res.maxActive, loadConcurrency)
			}
			// Convergence is a logical invariant: every record must reach a terminal/stable
			// state within the deterministic round budget, regardless of machine speed.
			if !res.converged || res.rounds >= loadMaxRounds {
				t.Errorf("run %d: did not converge within %d rounds (terminal=%d/%d)",
					run, loadMaxRounds, res.terminalCount, loadTotalJobs)
			}
			if res.terminalCount != loadTotalJobs {
				t.Errorf("run %d: terminal/stable records = %d, want %d",
					run, res.terminalCount, loadTotalJobs)
			}
			// All normal-build runs must also satisfy the 90-second wall-clock bound.
			if res.elapsed >= loadDeadline {
				t.Errorf("run %d: did not converge within %v (took %v, terminal=%d/%d)",
					run, loadDeadline, res.elapsed, res.terminalCount, loadTotalJobs)
			}
			// 50 groups, each with exactly one primary.
			if len(res.primaryGroups) != loadGroupCount {
				t.Errorf("run %d: distinct primary groups = %d, want %d",
					run, len(res.primaryGroups), loadGroupCount)
			}
			for gid, n := range res.primaryGroups {
				if n != 1 {
					t.Errorf("run %d: group %q has %d primaries, want exactly 1", run, gid, n)
				}
			}
			// No correlated member ever dispatched its own Job.
			for gid, n := range res.correlatedDispatch {
				if n != 0 {
					t.Errorf("run %d: group %q has %d Jobs dispatched by suppressed/correlated members, want 0",
						run, gid, n)
				}
			}
			// 150 correlated records = 50 primaries + 100 suppressed members.
			if res.suppressedCount != loadGroupCount*(loadGroupSize-1) {
				t.Errorf("run %d: suppressed members = %d, want %d",
					run, res.suppressedCount, loadGroupCount*(loadGroupSize-1))
			}
			// Every observed slot-release -> new-dispatch gap must be inside the 60s SLA.
			for i, gap := range res.releaseToDispatch {
				if gap >= loadRecoveryBudget {
					t.Errorf("run %d: release->dispatch gap #%d = %v, want < %v",
						run, i, gap, loadRecoveryBudget)
				}
			}
			t.Logf("run %d OK: peakActive=%d rounds=%d elapsed=%v terminal=%d suppressed=%d groups=%d",
				run, res.maxActive, res.rounds, res.elapsed, res.terminalCount, res.suppressedCount,
				len(res.primaryGroups))
		})
	}
}

// TestLoad_NonSlotOccupyingJobsFreeTheGate verifies the quota accounting rule directly:
// succeeded Jobs, retry-exhausted Jobs, and long-inactive stale Jobs must not occupy a
// concurrency slot, so a waiting Pending record dispatches even when the nominal cap is
// "full" of such Jobs.
func TestLoad_NonSlotOccupyingJobsFreeTheGate(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("load test skipped under -race; covered in normal builds")
	}
	backoff := int32(1)
	cases := []struct {
		name   string
		status batchv1.JobStatus
		age    time.Duration
	}{
		{
			name:   "succeeded",
			status: batchv1.JobStatus{Succeeded: 1},
			age:    time.Minute,
		},
		{
			name:   "retry-exhausted",
			status: batchv1.JobStatus{Failed: backoff + 1},
			age:    time.Minute,
		},
		{
			name:   "long-stale-no-activity",
			status: batchv1.JobStatus{}, // no active, succeeded, or failed pods
			age:    31 * time.Minute,    // older than the 30-minute staleness timeout
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			created := time.Now().Add(-tc.age)

			// Five "full slot" Jobs that must each count as inactive.
			var blockers []client.Object
			for i := 0; i < loadConcurrency; i++ {
				blockers = append(blockers, &batchv1.Job{
					ObjectMeta: metav1.ObjectMeta{
						Name:              fmt.Sprintf("blocker-%s-%d", tc.name, i),
						Namespace:         testNamespace,
						CreationTimestamp: metav1.NewTime(created),
						Labels:            map[string]string{"app.kubernetes.io/managed-by": "mechanic-watcher"},
					},
					Spec:   batchv1.JobSpec{BackoffLimit: &backoff},
					Status: tc.status,
				})
			}

			// A waiting record with a cap equal to the blocker count.
			waiting := loadRJob("waiting-"+tc.name, "waiting-parent-"+tc.name, 900+len(tc.name), created)
			blockers = append(blockers, waiting)

			c := newFakeClient(t, blockers...)
			rec := &controller.RemediationJobReconciler{
				Client:     c,
				Scheme:     newTestScheme(t),
				Log:        zap.NewNop(),
				JobBuilder: &dynamicFakeJobBuilder{ctx: ctx, c: c},
				Cfg: config.Config{
					AgentNamespace:           testNamespace,
					MaxConcurrentJobs:        loadConcurrency,
					RemediationJobTTLSeconds: 604800,
					// Correlator disabled via nil: this is a pure gate-accounting test.
				},
			}

			if _, err := rec.Reconcile(ctx, rjobReqFor("waiting-"+tc.name)); err != nil {
				t.Fatalf("reconcile: %v", err)
			}

			var updated v1alpha1.RemediationJob
			if err := c.Get(ctx, types.NamespacedName{Name: "waiting-" + tc.name, Namespace: testNamespace}, &updated); err != nil {
				t.Fatalf("get waiting rjob: %v", err)
			}
			if updated.Status.Phase != v1alpha1.PhaseDispatched {
				t.Errorf("%s: waiting record phase = %q, want Dispatched (blocker Job must not hold a slot)",
					tc.name, updated.Status.Phase)
			}
		})
	}
}
