package controller

import (
	"context"
	"fmt"
	"strings"
	"time"

	"go.uber.org/zap"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	v1alpha1 "github.com/lenaxia/k8s-mechanic/api/v1alpha1"
	"github.com/lenaxia/k8s-mechanic/internal/config"
	"github.com/lenaxia/k8s-mechanic/internal/correlator"
	"github.com/lenaxia/k8s-mechanic/internal/domain"
	"github.com/lenaxia/k8s-mechanic/internal/metrics"
)

//+kubebuilder:rbac:groups=remediation.mechanic.io,resources=remediationjobs,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=remediation.mechanic.io,resources=remediationjobs/status,verbs=get;update;patch
//+kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups="",resources=configmaps,verbs=get;delete,namespace=agent

// RemediationJobReconciler watches RemediationJob objects and drives the Job lifecycle.
// It is provider-agnostic — it acts on all RemediationJob objects regardless of source.
type RemediationJobReconciler struct {
	client.Client
	Scheme     *runtime.Scheme
	Log        *zap.Logger
	JobBuilder domain.JobBuilder
	// Cfg holds operator-wide configuration. MaxConcurrentJobs == 0 means unlimited.
	Cfg      config.Config
	Recorder record.EventRecorder
	// APIReader bypasses the controller-runtime informer cache for direct API server reads.
	// Used by fetchDryRunReport to avoid a race where the ConfigMap written by the agent
	// has not yet propagated to the local cache by the time the reconciler runs.
	// If nil, falls back to r.Client (cache-backed) — acceptable in test environments.
	APIReader client.Reader
	// Correlator holds jobs for the correlation window before dispatching.
	// nil disables correlation entirely (escape hatch).
	Correlator *correlator.Correlator
}

// Reconcile implements ctrl.Reconciler.
func (r *RemediationJobReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	var rjob v1alpha1.RemediationJob
	if err := r.Get(ctx, req.NamespacedName, &rjob); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	// Detect SinkRef.URL becoming non-empty for the first time on any reconcile
	// path. The agent writes SinkRef via kubectl patch which triggers a reconcile.
	// ConditionPRRecorded is used as an idempotency gate so the counter is
	// incremented exactly once per RemediationJob.
	if rjob.Status.SinkRef.URL != "" && !apimeta.IsStatusConditionTrue(rjob.Status.Conditions, v1alpha1.ConditionPRRecorded) {
		metrics.RecordPROpened()
		rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
			Type:               v1alpha1.ConditionPRRecorded,
			Status:             metav1.ConditionTrue,
			Reason:             "SinkRefObserved",
			Message:            "SinkRef.URL observed; prs_opened_total incremented",
			LastTransitionTime: metav1.Now(),
		})
		if patchErr := r.Status().Patch(ctx, &rjob, client.MergeFrom(rjobCopy)); patchErr != nil {
			// Non-fatal: metric was already incremented; log and continue.
			// On the next reconcile the condition will still be absent and the
			// metric will fire again, so there is a narrow double-count window
			// if the controller restarts before this patch succeeds. This is an
			// accepted limitation of in-memory Prometheus counters: they reset on
			// restart regardless, so at-least-once semantics are the best we can do.
			if r.Log != nil {
				r.Log.Warn("failed to patch PRRecorded condition; metric already incremented",
					zap.String("remediationJob", rjob.Name),
					zap.Error(patchErr),
				)
			}
		}
	}

	// Initialise phase: a freshly-created object arrives with Phase=="". Transition
	// to Pending immediately so the phase is never blank in kubectl output, and so
	// the rest of the reconcile logic can rely on only named phase constants.
	if rjob.Status.Phase == "" {
		rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		rjob.Status.Phase = v1alpha1.PhasePending
		if err := r.Status().Patch(ctx, &rjob, client.MergeFrom(rjobCopy)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	ttl := time.Duration(r.Cfg.RemediationJobTTLSeconds) * time.Second
	shortTTL := time.Duration(r.Cfg.RemediationJobShortTTLSeconds) * time.Second
	if shortTTL == 0 {
		shortTTL = 24 * time.Hour
	}

	switch rjob.Status.Phase {
	case v1alpha1.PhaseSucceeded:
		if rjob.Status.CompletedAt == nil {
			// Safety net: CompletedAt was never set (e.g. status patch was lost on a
			// prior reconcile, or the object was externally mutated). Set it now so the
			// TTL path can run correctly on the next reconcile.  Without this guard the
			// object would live forever in etcd and the dedup fingerprint would be
			// permanently suppressed.
			now := metav1.Now()
			rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
			rjobCopy.Status.CompletedAt = &now
			if err := r.Status().Patch(ctx, rjobCopy, client.MergeFrom(&rjob)); err != nil && !apierrors.IsNotFound(err) {
				return ctrl.Result{}, err
			}
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		// Choose TTL and clock-start based on PR merge state:
		//   PRMerged=true  → long TTL from PRMergedAt (or CompletedAt if PRMergedAt unset)
		//   PRMerged=false → short TTL from CompletedAt
		var deadline time.Time
		if rjob.Status.PRMerged {
			clockStart := rjob.Status.CompletedAt.Time
			if rjob.Status.PRMergedAt != nil {
				clockStart = rjob.Status.PRMergedAt.Time
			}
			deadline = clockStart.Add(ttl)
		} else {
			deadline = rjob.Status.CompletedAt.Time.Add(shortTTL)
		}
		if time.Now().Before(deadline) {
			return ctrl.Result{RequeueAfter: time.Until(deadline)}, nil
		}
		if err := r.Delete(ctx, &rjob); err != nil && !apierrors.IsNotFound(err) {
			return ctrl.Result{}, err
		}
		if r.Log != nil {
			r.Log.Info("RemediationJob deleted by TTL",
				zap.Bool("audit", true),
				zap.String("event", "remediationjob.deleted_ttl"),
				zap.String("remediationJob", rjob.Name),
				zap.String("namespace", rjob.Namespace),
				zap.String("prRef", rjob.Status.PRRef),
				zap.Bool("prMerged", rjob.Status.PRMerged),
			)
		}
		// CompletedAt is nil — the terminal status-patch for this job failed in a
		// prior reconcile (the owned-jobs sync set Phase=Succeeded but couldn't write
		// CompletedAt). Patch it now so the TTL clock can start on the next reconcile.
		rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		now := metav1.Now()
		rjob.Status.CompletedAt = &now
		if err := r.Status().Patch(ctx, &rjob, client.MergeFrom(rjobCopy)); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil

	case v1alpha1.PhaseFailed:
		return ctrl.Result{}, nil

	case v1alpha1.PhasePermanentlyFailed:
		return ctrl.Result{}, nil

	case v1alpha1.PhaseCancelled:
		return ctrl.Result{}, nil

	case v1alpha1.PhaseSuppressed:
		return ctrl.Result{}, nil

	case v1alpha1.PhaseDispatched, v1alpha1.PhaseRunning:
		// Fall through to Step 3 (owned-jobs sync). If the owned batch/v1 Job still
		// exists, Step 3 updates the phase from it and returns. If the owned job has
		// been GC'd, Step 3 finds no jobs and returns; the explicit guard below Step 3
		// then returns ctrl.Result{} to prevent double-dispatch.
	}

	// Step 3: list owned Jobs by label. This must run before the correlation block so
	// that jobs that already have an owned batch/v1 Job (e.g. dispatched, running, or
	// completed) are synced from that job's status immediately, without waiting for the
	// correlation window to elapse.
	var ownedJobs batchv1.JobList
	if err := r.List(ctx, &ownedJobs,
		client.InNamespace(r.Cfg.AgentNamespace),
		client.MatchingLabels{"remediation.mechanic.io/remediation-job": rjob.Name},
	); err != nil {
		return ctrl.Result{}, err
	}
	if len(ownedJobs.Items) > 0 {
		job := &ownedJobs.Items[0]
		newPhase := syncPhaseFromJob(job)
		rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		rjob.Status.Phase = newPhase
		var effectiveMaxRetries int32
		if newPhase == v1alpha1.PhaseSucceeded || newPhase == v1alpha1.PhaseFailed {
			if newPhase == v1alpha1.PhaseFailed {
				// Only increment RetryCount when transitioning *into* Failed for the
				// first time (not on subsequent reconciles of an already-Failed rjob).
				// rjobCopy holds the pre-mutation phase; rjob.Status.Phase has already
				// been set to newPhase above, so compare against the copy.
				if rjobCopy.Status.Phase != v1alpha1.PhaseFailed {
					rjob.Status.RetryCount++
				}
				maxRetries := rjob.Spec.MaxRetries
				if maxRetries <= 0 {
					maxRetries = 3
				}
				effectiveMaxRetries = maxRetries
				if rjob.Status.RetryCount >= maxRetries {
					rjob.Status.Phase = v1alpha1.PhasePermanentlyFailed
					apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
						Type:               v1alpha1.ConditionPermanentlyFailed,
						Status:             metav1.ConditionTrue,
						Reason:             "RetryCapReached",
						Message:            fmt.Sprintf("RetryCount %d reached MaxRetries %d", rjob.Status.RetryCount, maxRetries),
						LastTransitionTime: metav1.Now(),
					})
				} else {
					apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
						Type:               v1alpha1.ConditionJobFailed,
						Status:             metav1.ConditionTrue,
						Reason:             string(newPhase),
						LastTransitionTime: metav1.Now(),
					})
				}
			} else {
				apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
					Type:               v1alpha1.ConditionJobComplete,
					Status:             metav1.ConditionTrue,
					Reason:             string(newPhase),
					LastTransitionTime: metav1.Now(),
				})
			}

			if rjob.Status.CompletedAt == nil {
				now := metav1.Now()
				rjob.Status.CompletedAt = &now
			}
			// Emit job duration metric on terminal transitions (first time only,
			// while CompletedAt is being set for the first time this reconcile).
			// rjobCopy.Status.CompletedAt == nil means we just set it above.
			if rjobCopy.Status.CompletedAt == nil && rjob.Status.DispatchedAt != nil {
				outcome := metrics.OutcomeSucceeded
				if rjob.Status.Phase == v1alpha1.PhasePermanentlyFailed {
					outcome = metrics.OutcomePermanentlyFailed
				} else if newPhase == v1alpha1.PhaseFailed {
					outcome = metrics.OutcomeFailed
				}
				fp12 := ""
				if len(rjob.Spec.Fingerprint) >= 12 {
					fp12 = rjob.Spec.Fingerprint[:12]
				}
				metrics.ObserveJobDuration(fp12, outcome,
					rjob.Status.DispatchedAt.Time,
					rjob.Status.CompletedAt.Time,
				)
			}
		}
		if rjob.Status.JobRef == "" {
			rjob.Status.JobRef = job.Name
		}
		if newPhase == v1alpha1.PhaseSucceeded &&
			job.Annotations["mechanic.io/dry-run"] == "true" &&
			rjob.Status.Message == "" {
			rjob.Status.Message = r.fetchDryRunReport(ctx, &rjob)
		}
		if err := r.Status().Patch(ctx, &rjob, client.MergeFrom(rjobCopy)); err != nil {
			return ctrl.Result{}, err
		}
		if r.Log != nil && (newPhase == v1alpha1.PhaseSucceeded || newPhase == v1alpha1.PhaseFailed) {
			switch {
			case newPhase == v1alpha1.PhaseSucceeded:
				r.Log.Info("agent job terminal",
					zap.Bool("audit", true),
					zap.String("event", "job.succeeded"),
					zap.String("remediationJob", rjob.Name),
					zap.String("job", job.Name),
					zap.String("namespace", rjob.Namespace),
					zap.String("prRef", rjob.Status.PRRef),
				)
			case rjob.Status.Phase == v1alpha1.PhasePermanentlyFailed:
				r.Log.Info("agent job permanently failed",
					zap.Bool("audit", true),
					zap.String("event", "job.permanently_failed"),
					zap.String("remediationJob", rjob.Name),
					zap.String("job", job.Name),
					zap.String("namespace", rjob.Namespace),
					zap.Int32("retryCount", rjob.Status.RetryCount),
					zap.Int32("maxRetries", effectiveMaxRetries),
				)
			case newPhase == v1alpha1.PhaseFailed:
				r.Log.Info("agent job terminal",
					zap.Bool("audit", true),
					zap.String("event", "job.failed"),
					zap.String("remediationJob", rjob.Name),
					zap.String("job", job.Name),
					zap.String("namespace", rjob.Namespace),
					zap.String("prRef", rjob.Status.PRRef),
				)
			}
		}
		if r.Recorder != nil {
			switch newPhase {
			case v1alpha1.PhaseSucceeded:
				prRef := rjob.Status.PRRef
				if prRef != "" {
					r.Recorder.Eventf(&rjob, corev1.EventTypeNormal, "JobSucceeded",
						"Agent Job completed; PR: %s", prRef)
				} else {
					r.Recorder.Event(&rjob, corev1.EventTypeNormal, "JobSucceeded",
						"Agent Job completed")
				}
			case v1alpha1.PhaseFailed:
				if rjob.Status.Phase == v1alpha1.PhasePermanentlyFailed {
					r.Recorder.Eventf(&rjob, corev1.EventTypeWarning, "JobPermanentlyFailed",
						"Agent Job permanently failed after %d attempt(s); no further retries", rjob.Status.RetryCount)
				} else {
					r.Recorder.Eventf(&rjob, corev1.EventTypeWarning, "JobFailed",
						"Agent Job failed after %d attempt(s)", job.Status.Failed)
				}
			}
		}
		return ctrl.Result{}, nil
	}

	// Guard: PhaseDispatched / PhaseRunning jobs whose owned batch/v1 Job has been
	// GC'd must NOT dispatch a second Job. There is nothing left to do until a new
	// finding triggers a fresh Pending → Dispatched cycle.
	if rjob.Status.Phase == v1alpha1.PhaseDispatched || rjob.Status.Phase == v1alpha1.PhaseRunning {
		return ctrl.Result{}, nil
	}

	// Correlation window hold: if correlation is enabled, optionally hold jobs for
	// CorrelationWindowSeconds to allow peer findings to appear, then run
	// the correlator before dispatching. When window==0 the hold is skipped but
	// the correlator still runs. This block runs AFTER the owned-jobs sync above
	// so that jobs with an existing batch/v1 Job are not blocked by the window hold.
	if r.Correlator != nil {
		window := time.Duration(r.Cfg.CorrelationWindowSeconds) * time.Second
		if window > 0 {
			age := time.Since(rjob.CreationTimestamp.Time)
			if age < window {
				return ctrl.Result{RequeueAfter: window - age}, nil
			}
		}
		peers, peersErr := r.pendingPeers(ctx, &rjob)
		if peersErr != nil {
			return ctrl.Result{}, fmt.Errorf("listing pending peers: %w", peersErr)
		}
		group, found, err := r.Correlator.Evaluate(ctx, &rjob, peers, r.Client)
		if err != nil {
			return ctrl.Result{}, fmt.Errorf("correlator evaluate: %w", err)
		}
		if found {
			// Stable group identity: reuse an ID already persisted by a prior
			// reconcile so every member records the same group ID even though a
			// correlation rule mints a fresh ID on each evaluation.
			group.GroupID = resolveStableGroupID(&rjob, group.GroupID)

			if group.PrimaryUID != rjob.UID {
				// Non-primary member. Locate the primary across ALL phases — a primary
				// that already dispatched is alive even though it left the Pending peer
				// set. Only a deleted or terminally-failed primary can free its members.
				primary, primaryExists, findErr := r.findCorrelationPrimary(ctx, group.PrimaryUID)
				if findErr != nil {
					return ctrl.Result{}, findErr
				}

				if primaryExists {
					switch primary.Status.Phase {
					case v1alpha1.PhasePending:
						// Primary is still waiting out its own window. Stay Pending and
						// requeue: the primary's reconcile aggregates this member's finding
						// and suppresses it when its window elapses. Self-suppressing now
						// would hide the finding from the primary's aggregation.
						return ctrl.Result{RequeueAfter: correlationRequeueInterval}, nil
					case v1alpha1.PhaseDispatched, v1alpha1.PhaseRunning, v1alpha1.PhaseSucceeded:
						// The primary owns (or has completed) the group investigation.
						// Suppress now using the primary's recorded group ID so the member
						// is traceable to the primary and never occupies a concurrency slot.
						memberGroupID := group.GroupID
						if id := primary.Status.CorrelationGroupID; id != "" {
							memberGroupID = id
						} else if id := primary.Labels[domain.CorrelationGroupIDLabel]; id != "" {
							memberGroupID = id
						}
						if err := r.transitionSuppressed(ctx, &rjob, memberGroupID, group.PrimaryUID); err != nil {
							return ctrl.Result{}, err
						}
						return ctrl.Result{}, nil
					default:
						// Primary reached a failed/cancelled terminal phase — treat it as
						// unavailable and fall through to the grace-period solo fallback.
					}
				}

				// Primary is deleted or terminally failed. Wait out the grace period to
				// ride out transient disappearances (cache lag, object replacement), then
				// promote this member to an independent dispatch so the group never wedges.
				gracePeriod := 3 * window
				if time.Since(rjob.CreationTimestamp.Time) <= gracePeriod+window {
					if r.Log != nil {
						r.Log.Warn("correlation: primary unavailable; holding member for grace period before solo fallback",
							zap.String("remediationJob", rjob.Name),
							zap.String("expectedPrimaryUID", string(group.PrimaryUID)),
						)
					}
					return ctrl.Result{RequeueAfter: correlationRequeueInterval}, nil
				}
				if r.Log != nil {
					r.Log.Warn("correlation: primary disappeared after grace period; falling back to solo dispatch",
						zap.String("remediationJob", rjob.Name),
						zap.String("expectedPrimaryUID", string(group.PrimaryUID)),
					)
				}
				// Fall through to the concurrency gate and solo dispatch below.
			} else {
				// Primary path: suppress correlated peers BEFORE acquiring a concurrency
				// slot, so members never occupy quota and are suppressed even when the gate
				// is currently full.
				if err := r.suppressCorrelatedPeers(ctx, peers, group); err != nil {
					return ctrl.Result{}, err
				}
				if err := r.recordPrimaryGroup(ctx, &rjob, group.GroupID); err != nil {
					return ctrl.Result{}, err
				}
				if r.Log != nil {
					r.Log.Info("dispatching correlated primary",
						zap.String("remediationJob", rjob.Name),
						zap.String("rule", group.Rule),
						zap.String("groupID", group.GroupID),
						zap.Int("correlatedPeers", len(group.CorrelatedUIDs)),
					)
				}
				// The primary is subject to the same concurrency gate as solo jobs. If the
				// gate is full it stays Pending (peers are already suppressed) and resumes
				// through the recovery path below once a slot frees — it never wedges.
				if limited, result, gateErr := r.concurrencyGate(ctx); gateErr != nil {
					return ctrl.Result{}, gateErr
				} else if limited {
					return result, nil
				}
				return ctrl.Result{}, r.dispatch(ctx, &rjob, group.AllFindings)
			}
		}

		if rjob.Status.CorrelationGroupID != "" && rjob.Status.Phase == v1alpha1.PhasePending {
			var allPeers v1alpha1.RemediationJobList
			if listErr := r.List(ctx, &allPeers,
				client.InNamespace(r.Cfg.AgentNamespace),
				client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
			); listErr != nil {
				return ctrl.Result{}, fmt.Errorf("listing peers for correlation recovery: %w", listErr)
			}
			groupID := rjob.Status.CorrelationGroupID
			var recoveredFindings []v1alpha1.FindingSpec
			for i := range allPeers.Items {
				p := &allPeers.Items[i]
				if p.UID == rjob.UID {
					continue
				}
				if p.Status.CorrelationGroupID != groupID {
					continue
				}
				switch p.Status.Phase {
				case v1alpha1.PhaseSuppressed:
					recoveredFindings = append(recoveredFindings, p.Spec.Finding)
				case v1alpha1.PhasePending:
					// Defensive: a partial prior reconcile left this member Pending.
					// Re-suppress it now (idempotent, phase-guarded) so it cannot dispatch
					// independently, and still include its finding in the investigation.
					if err := r.transitionSuppressed(ctx, p, groupID, rjob.UID); err != nil {
						return ctrl.Result{}, err
					}
					recoveredFindings = append(recoveredFindings, p.Spec.Finding)
				}
			}
			if len(recoveredFindings) == 0 && r.Log != nil {
				r.Log.Warn("correlation recovery: no suppressed peers found for group; dispatching primary as solo",
					zap.String("remediationJob", rjob.Name),
					zap.String("groupID", groupID),
				)
			}
			if rjob.Labels[domain.CorrelationGroupIDLabel] == "" {
				rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
				if rjob.Labels == nil {
					rjob.Labels = make(map[string]string)
				}
				rjob.Labels[domain.CorrelationGroupIDLabel] = groupID
				rjob.Labels[domain.CorrelationGroupRoleLabel] = domain.CorrelationRolePrimary
				if err := r.Patch(ctx, &rjob, client.MergeFrom(rjobCopy)); err != nil {
					return ctrl.Result{}, err
				}
			}
			if limited, result, err := r.concurrencyGate(ctx); err != nil {
				return ctrl.Result{}, err
			} else if limited {
				return result, nil
			}
			return ctrl.Result{}, r.dispatch(ctx, &rjob, recoveredFindings)
		}
	}

	// Step 4: check MAX_CONCURRENT_JOBS.
	if limited, result, err := r.concurrencyGate(ctx); err != nil {
		return ctrl.Result{}, err
	} else if limited {
		return result, nil
	}

	// Step 5+6+7: build, create, and dispatch the Job with no correlated findings.
	return ctrl.Result{}, r.dispatch(ctx, &rjob, nil)
}

// DryRunCMName returns the name of the ConfigMap written by the agent at the
// end of a dry-run job. The name mirrors the Job name (mechanic-agent-<fp12>)
// so the controller can derive it directly from the RJob fingerprint.
// Exported so tests can derive the expected name without duplicating the logic.
func DryRunCMName(fingerprint string) string {
	if len(fingerprint) > 12 {
		fingerprint = fingerprint[:12]
	}
	return "mechanic-dryrun-" + fingerprint
}

// fetchDryRunReport reads the dry-run report ConfigMap written by the agent,
// assembles the report+patch content, then deletes the ConfigMap.
// The ConfigMap name is derived from rjob.Spec.Fingerprint.
//
// The Get uses APIReader (direct API server read) to bypass the controller-runtime
// informer cache. The agent writes the ConfigMap just before the pod exits; the
// reconciler fires almost immediately on Job status change. If we used the cached
// client, there is a window where the informer has not yet synced the new CM and
// returns NotFound. Combined with the idempotency guard on rjob.Status.Message,
// that would permanently lose the report for that run.
func (r *RemediationJobReconciler) fetchDryRunReport(ctx context.Context, rjob *v1alpha1.RemediationJob) string {
	cmName := DryRunCMName(rjob.Spec.Fingerprint)

	// Prefer the direct API reader; fall back to the cached client only in
	// environments (e.g. unit tests) where APIReader is not wired up.
	reader := r.APIReader
	if reader == nil {
		reader = r.Client
	}

	var cm corev1.ConfigMap
	if err := reader.Get(ctx, types.NamespacedName{
		Namespace: r.Cfg.AgentNamespace,
		Name:      cmName,
	}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Sprintf("dry-run report unavailable: ConfigMap %s/%s not found (agent may have crashed before writing it)", r.Cfg.AgentNamespace, cmName)
		}
		return fmt.Sprintf("dry-run report unavailable: get ConfigMap: %v", err)
	}

	report := cm.Data["report"]
	patch := cm.Data["patch"]

	var sb strings.Builder
	sb.WriteString(report)
	if patch != "" {
		sb.WriteString("\n\n=== PROPOSED PATCH ===\n")
		sb.WriteString(patch)
		sb.WriteString("\n=== END PATCH ===")
	}

	// Best-effort delete — if this fails the CM is orphaned but harmless;
	// the idempotency guard on rjob.Status.Message prevents re-reading it.
	_ = r.Delete(ctx, &cm)

	return strings.TrimSpace(sb.String())
}

// syncPhaseFromJob maps the current state of a batch/v1 Job to a RemediationJobPhase.
func syncPhaseFromJob(job *batchv1.Job) v1alpha1.RemediationJobPhase {
	if job.Status.Succeeded > 0 {
		return v1alpha1.PhaseSucceeded
	}
	var backoffLimit int32 = 6
	if job.Spec.BackoffLimit != nil {
		backoffLimit = *job.Spec.BackoffLimit
	}
	if job.Status.Failed >= backoffLimit+1 {
		return v1alpha1.PhaseFailed
	}
	if job.Status.Active > 0 {
		return v1alpha1.PhaseRunning
	}
	return v1alpha1.PhaseDispatched
}

// pendingPeers lists all Pending RemediationJob objects in AgentNamespace,
// excluding the candidate itself. Returns an error if the API server is unavailable
// so the caller can requeue rather than silently treating the cluster as having zero peers.
// The managed-by label selector restricts the list to mechanic-owned objects, preventing
// O(N) full-namespace scans from amplifying into O(N²) API-server load on every reconcile.
//
// Contract: this function only returns jobs that carry app.kubernetes.io/managed-by=mechanic-watcher.
// RemediationJobs created without this label (e.g. manually) are invisible to correlation.
// SourceProviderReconciler always sets this label at creation time — see provider.go.
func (r *RemediationJobReconciler) pendingPeers(ctx context.Context, candidate *v1alpha1.RemediationJob) ([]*v1alpha1.RemediationJob, error) {
	var list v1alpha1.RemediationJobList
	if err := r.List(ctx, &list,
		client.InNamespace(r.Cfg.AgentNamespace),
		client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
	); err != nil {
		return nil, err
	}
	peers := make([]*v1alpha1.RemediationJob, 0, len(list.Items))
	for i := range list.Items {
		p := &list.Items[i]
		if p.UID == candidate.UID {
			continue
		}
		if p.Status.Phase != v1alpha1.PhasePending {
			continue
		}
		peers = append(peers, p)
	}
	return peers, nil
}

// correlationRequeueInterval is the wait used by non-primary members whose primary
// is still Pending, and by members holding through the grace period after a primary
// becomes unavailable. It is deliberately short so that quota recovery stays well
// inside the operational "resume within 60s of a freed slot" requirement, while still
// bounding the number of reconcile loops while waiting.
const correlationRequeueInterval = 5 * time.Second

// resolveStableGroupID returns the correlation group ID this member should record,
// preferring an ID already persisted on the candidate over the freshly-minted ID a
// rule generates on every evaluation. The rule-provided ID is the last resort.
// A stable ID is what lets suppressed members trace back to the primary across
// repeated reconciles.
func resolveStableGroupID(rjob *v1alpha1.RemediationJob, ruleGroupID string) string {
	if existing := rjob.Status.CorrelationGroupID; existing != "" {
		return existing
	}
	if existing := rjob.Labels[domain.CorrelationGroupIDLabel]; existing != "" {
		return existing
	}
	return ruleGroupID
}

// findCorrelationPrimary locates the group primary across ALL lifecycle phases, not
// just the Pending peer set. This is the fix for the liveness false-negative: a primary
// that has already dispatched (and therefore left pendingPeers) is still alive and must
// keep its members suppressed, not be mistaken for "gone".
//
// Returns (primary, true, nil) when the UID resolves to an existing object. A primary
// in a failed/cancelled terminal phase is reported as existing; the caller decides
// whether a terminal primary should release its members.
func (r *RemediationJobReconciler) findCorrelationPrimary(
	ctx context.Context,
	primaryUID types.UID,
) (*v1alpha1.RemediationJob, bool, error) {
	var allInNS v1alpha1.RemediationJobList
	if err := r.List(ctx, &allInNS,
		client.InNamespace(r.Cfg.AgentNamespace),
		client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
	); err != nil {
		return nil, false, fmt.Errorf("listing all jobs to check primary liveness: %w", err)
	}
	for i := range allInNS.Items {
		if allInNS.Items[i].UID == primaryUID {
			return &allInNS.Items[i], true, nil
		}
	}
	return nil, false, nil
}

// recordPrimaryGroup persists the group ID on the primary: its status field and its
// group-id/role labels. Both patches are idempotent and use pre-mutation deep copies so
// repeated reconciles do not churn the object. The primary records the same group ID that
// suppressed members carry, making the primary↔member relationship fully traceable.
func (r *RemediationJobReconciler) recordPrimaryGroup(
	ctx context.Context,
	rjob *v1alpha1.RemediationJob,
	groupID string,
) error {
	if rjob.Status.CorrelationGroupID != groupID {
		statusCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		rjob.Status.CorrelationGroupID = groupID
		if err := r.Status().Patch(ctx, rjob, client.MergeFrom(statusCopy)); err != nil {
			return err
		}
	}
	if rjob.Labels[domain.CorrelationGroupIDLabel] != groupID ||
		rjob.Labels[domain.CorrelationGroupRoleLabel] != domain.CorrelationRolePrimary {
		labelCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
		if rjob.Labels == nil {
			rjob.Labels = make(map[string]string)
		}
		rjob.Labels[domain.CorrelationGroupIDLabel] = groupID
		rjob.Labels[domain.CorrelationGroupRoleLabel] = domain.CorrelationRolePrimary
		if err := r.Patch(ctx, rjob, client.MergeFrom(labelCopy)); err != nil {
			return err
		}
	}
	return nil
}

// suppressCorrelatedPeers calls transitionSuppressed on every peer whose UID
// appears in group.CorrelatedUIDs. It is called by the primary job's reconcile
// to suppress all non-primary members of the group before the primary dispatches,
// ensuring they cannot dispatch independently.
func (r *RemediationJobReconciler) suppressCorrelatedPeers(
	ctx context.Context,
	peers []*v1alpha1.RemediationJob,
	group correlator.CorrelationGroup,
) error {
	correlated := make(map[types.UID]struct{}, len(group.CorrelatedUIDs))
	for _, uid := range group.CorrelatedUIDs {
		correlated[uid] = struct{}{}
	}
	for _, peer := range peers {
		if _, ok := correlated[peer.UID]; !ok {
			continue
		}
		if err := r.transitionSuppressed(ctx, peer, group.GroupID, group.PrimaryUID); err != nil {
			return err
		}
	}
	return nil
}

// dispatch builds and creates the batch/v1 Job, then patches the RemediationJob
// status to Dispatched. correlatedFindings is non-nil when this is a correlated
// primary job; nil means single-finding dispatch.
func (r *RemediationJobReconciler) dispatch(
	ctx context.Context,
	rjob *v1alpha1.RemediationJob,
	correlatedFindings []v1alpha1.FindingSpec,
) error {
	if domain.DetectInjection(rjob.Spec.Finding.Errors) || domain.DetectInjection(rjob.Spec.Finding.Details) {
		if r.Log != nil {
			r.Log.Warn("injection detected in RemediationJob spec — suppressing dispatch",
				zap.Bool("audit", true),
				zap.String("event", "finding.injection_detected"),
				zap.String("source", "controller"),
				zap.String("remediationJob", rjob.Name),
				zap.String("namespace", rjob.Namespace),
			)
		}
		if r.Cfg.InjectionDetectionAction == "suppress" {
			rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
			rjob.Status.Phase = v1alpha1.PhasePermanentlyFailed
			apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
				Type:               v1alpha1.ConditionPermanentlyFailed,
				Status:             metav1.ConditionTrue,
				Reason:             "InjectionDetected",
				Message:            "injection pattern detected in finding; dispatch suppressed",
				LastTransitionTime: metav1.Now(),
			})
			return r.Status().Patch(ctx, rjob, client.MergeFrom(rjobCopy))
		}
	}

	job, err := r.JobBuilder.Build(rjob, correlatedFindings)
	if err != nil {
		return fmt.Errorf("building Job: %w", err)
	}

	if err := r.Create(ctx, job); err != nil {
		if apierrors.IsAlreadyExists(err) {
			var existing batchv1.Job
			if getErr := r.Get(ctx, client.ObjectKeyFromObject(job), &existing); getErr != nil {
				return getErr
			}
			rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
			rjob.Status.Phase = syncPhaseFromJob(&existing)
			if rjob.Status.JobRef == "" {
				rjob.Status.JobRef = existing.Name
			}
			if patchErr := r.Status().Patch(ctx, rjob, client.MergeFrom(rjobCopy)); patchErr != nil {
				return patchErr
			}
			if r.Recorder != nil {
				r.Recorder.Eventf(rjob, corev1.EventTypeNormal, "JobDispatched",
					"Created agent Job %s", job.Name)
			}
			return nil
		}
		return fmt.Errorf("creating Job: %w", err)
	}

	rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
	now := metav1.Now()
	rjob.Status.Phase = v1alpha1.PhaseDispatched
	rjob.Status.JobRef = job.Name
	rjob.Status.DispatchedAt = &now
	apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
		Type:               v1alpha1.ConditionJobDispatched,
		Status:             metav1.ConditionTrue,
		Reason:             "JobCreated",
		LastTransitionTime: now,
	})
	if err := r.Status().Patch(ctx, rjob, client.MergeFrom(rjobCopy)); err != nil {
		return err
	}

	if r.Log != nil {
		r.Log.Info("dispatched agent job",
			zap.Bool("audit", true),
			zap.String("event", "job.dispatched"),
			zap.String("remediationJob", rjob.Name),
			zap.String("job", job.Name),
			zap.String("namespace", job.Namespace),
		)
	}
	if r.Recorder != nil {
		r.Recorder.Eventf(rjob, corev1.EventTypeNormal, "JobDispatched",
			"Created agent Job %s", job.Name)
	}
	return nil
}

// transitionSuppressed patches the RemediationJob to PhaseSuppressed, sets
// CorrelationGroupID, appends the ConditionCorrelationSuppressed condition,
// and labels the object with its correlation group role.
// It is idempotent: if the job is already Suppressed it returns nil without
// re-patching (avoids spurious LastTransitionTime churn on re-reconcile).
// It also guards against stale-read races: if the job transitioned out of Pending
// between pendingPeers() and this call (e.g. it was dispatched by another goroutine),
// it is skipped — only Pending jobs should be suppressed.
func (r *RemediationJobReconciler) transitionSuppressed(
	ctx context.Context,
	rjob *v1alpha1.RemediationJob,
	groupID string,
	primaryUID types.UID,
) error {
	// Idempotency guard: skip if already suppressed — avoids spurious condition churn.
	if rjob.Status.Phase == v1alpha1.PhaseSuppressed {
		return nil
	}
	// Phase guard: only suppress Pending jobs. If the job transitioned out of Pending
	// between pendingPeers() listing it and this suppression call (stale-read race),
	// do not touch it — patching a non-Pending job would corrupt its terminal state.
	if rjob.Status.Phase != v1alpha1.PhasePending {
		return nil
	}
	rjobCopy := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
	rjob.Status.Phase = v1alpha1.PhaseSuppressed
	rjob.Status.CorrelationGroupID = groupID
	apimeta.SetStatusCondition(&rjob.Status.Conditions, metav1.Condition{
		Type:               v1alpha1.ConditionCorrelationSuppressed,
		Status:             metav1.ConditionTrue,
		Reason:             "CorrelatedGroupFound",
		Message:            fmt.Sprintf("suppressed: primary job UID %s handles investigation", string(primaryUID)),
		LastTransitionTime: metav1.Now(),
	})
	metrics.RecordSuppressed(metrics.ReasonCorrelationSuppressed)
	if err := r.Status().Patch(ctx, rjob, client.MergeFrom(rjobCopy)); err != nil {
		return err
	}

	rjobCopy2 := rjob.DeepCopyObject().(*v1alpha1.RemediationJob)
	if rjob.Labels == nil {
		rjob.Labels = make(map[string]string)
	}
	rjob.Labels[domain.CorrelationGroupIDLabel] = groupID
	rjob.Labels[domain.CorrelationGroupRoleLabel] = domain.CorrelationRoleCorrelated
	return r.Patch(ctx, rjob, client.MergeFrom(rjobCopy2))
}

// jobStalenessTimeout is the maximum age a batch/v1 Job may have with no active
// pods, no successful pods, and no recorded failure before the concurrency gate
// stops counting it as active. This guards against Jobs that are stuck in an
// unknown intermediate state (e.g. node failure between pod scheduling and pod
// start) from permanently blocking new dispatch.
const jobStalenessTimeout = 30 * time.Minute

// concurrencyGateRequeueInterval is how long a Pending record waits before re-checking
// the concurrency gate when every slot is occupied. At 10s a freed slot is re-offered
// within a few reconcile cycles, comfortably inside the 60s recovery requirement, while
// bounding API-server load when the queue is saturated.
const concurrencyGateRequeueInterval = 10 * time.Second

// isJobActive returns true when a batch/v1 Job should count against the
// MaxConcurrentJobs limit. A job is considered inactive (terminal) when any of
// the following hold:
//
//   - It has at least one succeeded pod (job completed successfully).
//   - It has exhausted its backoffLimit: status.Failed >= backoffLimit+1.
//     Kubernetes does not always set CompletionTime in this case, so testing
//     CompletionTime alone produces false negatives.
//   - It is older than jobStalenessTimeout with no active, succeeded, or failed
//     pods — it is stuck in an unknown intermediate state and should not hold a slot.
func isJobActive(j *batchv1.Job) bool {
	if j.Status.Succeeded > 0 {
		return false
	}
	var backoffLimit int32 = 6
	if j.Spec.BackoffLimit != nil {
		backoffLimit = *j.Spec.BackoffLimit
	}
	if j.Status.Failed >= backoffLimit+1 {
		return false
	}
	if j.Status.Active == 0 && j.Status.Failed == 0 &&
		time.Since(j.CreationTimestamp.Time) > jobStalenessTimeout {
		return false
	}
	return true
}

// concurrencyGate checks whether the current number of active batch/v1 Jobs
// has reached MaxConcurrentJobs. When MaxConcurrentJobs==0 the gate is always open.
// Returns (true, result, nil) when limited; (false, {}, nil) when the gate is open;
// (false, {}, err) on a list error.
func (r *RemediationJobReconciler) concurrencyGate(ctx context.Context) (bool, ctrl.Result, error) {
	if r.Cfg.MaxConcurrentJobs == 0 {
		return false, ctrl.Result{}, nil
	}
	var jobs batchv1.JobList
	if err := r.List(ctx, &jobs,
		client.InNamespace(r.Cfg.AgentNamespace),
		client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
	); err != nil {
		return false, ctrl.Result{}, err
	}
	activeCount := 0
	for i := range jobs.Items {
		if isJobActive(&jobs.Items[i]) {
			activeCount++
		}
	}
	// Update active jobs gauge. Always set regardless of gate outcome so
	// the metric reflects the true count even when the gate is not triggered.
	metrics.SetActiveJobs(activeCount)

	// Count Pending RemediationJobs so operators can detect slot exhaustion.
	var pendingJobs v1alpha1.RemediationJobList
	if err := r.List(ctx, &pendingJobs,
		client.InNamespace(r.Cfg.AgentNamespace),
		client.MatchingLabels{"app.kubernetes.io/managed-by": "mechanic-watcher"},
	); err == nil {
		pendingCount := 0
		for i := range pendingJobs.Items {
			if pendingJobs.Items[i].Status.Phase == v1alpha1.PhasePending {
				pendingCount++
			}
		}
		metrics.SetPendingJobs(pendingCount)
	}

	if activeCount >= r.Cfg.MaxConcurrentJobs {
		// The record stays Pending and is re-checked on this interval. Keeping it short
		// guarantees that a slot freed by a terminal/stale Job is re-offered well within
		// the operational "resume within 60s" SLA even if no watch event wakes the queue.
		return true, ctrl.Result{RequeueAfter: concurrencyGateRequeueInterval}, nil
	}
	return false, ctrl.Result{}, nil
}

// SetupWithManager registers the reconciler with the controller manager.
func (r *RemediationJobReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.RemediationJob{}).
		Owns(&batchv1.Job{}).
		Complete(r)
}
