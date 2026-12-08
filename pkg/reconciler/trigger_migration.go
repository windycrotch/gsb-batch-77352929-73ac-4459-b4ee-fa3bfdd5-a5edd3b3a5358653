package reconciler

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// This file turns trigger-type migration into a convergent state transition.
//
// The desired trigger resource set is a pure function of the LakeFlow spec:
//
//	schedule   -> exactly one canonical CronWorkflow named <lakeflow-name>
//	              (the renderer has always used the LakeFlow name for it) plus
//	              the newest versioned WorkflowTemplate it references.
//	dependency -> WorkflowTemplate only (the external lake-watcher creates
//	              Workflow instances).
//	immediate  -> WorkflowTemplate plus a one-shot Workflow on first creation;
//	              spec updates never recreate one-shot Workflows (see
//	              preProcessForUpdate).
//
// Convergence is driven by OBSERVING the actual labeled CronWorkflow set in
// the cluster (not only status fields), so stale status, duplicate
// CronWorkflows left by interleaved edits, and failed prior cleanups all
// self-heal on the next reconciliation. The per-LakeFlow keyed lock below
// additionally serializes concurrent Process calls inside one process. The
// cluster-state algorithm itself stays lock-free and correct across controller
// replicas because the canonical CronWorkflow name is stable, applies are
// idempotent, and pruning is list-based.

// lakeFlowKeyedLocks serializes reconciliation of the same LakeFlow within
// this process. Controller-runtime normally runs a single worker per
// controller, but Process is also invoked directly by tests and can be driven
// by overlapping events; the lock removes interleaved CRUD bursts for one
// LakeFlow. Cross-replica safety comes from canonical naming + label-list
// pruning + idempotent CRUD, not from this lock.
var lakeFlowKeyedLocks = newKeyedMutexRegistry()

// keyedMutexRegistry maps a namespaced LakeFlow key to a *sync.Mutex.
type keyedMutexRegistry struct {
	mu sync.Map // string -> *sync.Mutex
}

func newKeyedMutexRegistry() *keyedMutexRegistry {
	return &keyedMutexRegistry{}
}

// Lock acquires the mutex for the given namespaced LakeFlow and returns the
// unlock function. The registry is intentionally unbounded by the number of
// LakeFlows; the operator's cardinality is bounded by the cluster scale.
func (r *keyedMutexRegistry) Lock(namespace, name string) func() {
	key := namespace + "/" + name
	actual, _ := r.mu.LoadOrStore(key, &sync.Mutex{})
	mu := actual.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// cronCleanupFailure records one obsolete CronWorkflow whose deletion failed.
// The error is retained verbatim so status conditions can carry diagnostics
// and the next reconciliation can retry the exact resource.
type cronCleanupFailure struct {
	Name      string
	Namespace string
	Err       error
}

// TriggerMigrationReport is the structured outcome of CronWorkflow
// convergence for one reconciliation. It is attached to ReconcileResult so
// the status layer can persist diagnosable migration state.
type TriggerMigrationReport struct {
	Namespace    string
	LakeFlowName string

	// PreviousCronWorkflow is the CronWorkflow name tracked in status before
	// this pass (evidence of the previous schedule trigger), if any.
	PreviousCronWorkflow string

	// DesiredClass is the trigger class implied by the current spec.
	DesiredClass workflowTriggerClass

	// CanonicalCronName is the stable CronWorkflow name for schedule mode;
	// empty for dependency/immediate.
	CanonicalCronName string

	// ListedCronWorkflows is the set of managed CronWorkflow names observed
	// by the label list before pruning (diagnostics/tests).
	ListedCronWorkflows []string

	// DeletedCronWorkflows lists names successfully removed (or already gone).
	DeletedCronWorkflows []string

	// CleanupFailures lists deletions that failed. When non-empty the
	// migration has not fully converged and the caller must keep retrying.
	CleanupFailures []cronCleanupFailure
}

// PendingCleanup reports whether at least one obsolete CronWorkflow remains
// because its deletion failed.
func (m *TriggerMigrationReport) PendingCleanup() bool {
	return m != nil && len(m.CleanupFailures) > 0
}

// DiagnosticMessage renders an operator-readable summary of cleanup failures
// for a status condition / Kubernetes event.
func (m *TriggerMigrationReport) DiagnosticMessage() string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Trigger migration to %s for %s/%s incomplete: %d CronWorkflow deletion(s) failed",
		m.DesiredClass, m.Namespace, m.LakeFlowName, len(m.CleanupFailures))
	for _, f := range m.CleanupFailures {
		fmt.Fprintf(&b, "; %s/%s: %v", f.Namespace, f.Name, f.Err)
	}
	return b.String()
}

// ConvergedMessage renders a stable success message for the migration
// condition. It avoids volatile counts/timestamps so the condition's
// LastTransitionTime does not churn every loop.
func (m *TriggerMigrationReport) ConvergedMessage() string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Trigger resources converged to %s trigger", m.DesiredClass)
	if len(m.DeletedCronWorkflows) > 0 {
		fmt.Fprintf(&b, "; removed obsolete CronWorkflow(s): %s", strings.Join(m.DeletedCronWorkflows, ","))
	}
	if m.DesiredClass == triggerClassSchedule && m.CanonicalCronName != "" {
		fmt.Fprintf(&b, "; canonical CronWorkflow %s is in place", m.CanonicalCronName)
	}
	return b.String()
}

// cleanupError builds the error returned to the controller when one or more
// obsolete CronWorkflows could not be deleted. It is nil when the cleanup set
// was fully converged.
func (m *TriggerMigrationReport) cleanupError() error {
	if !m.PendingCleanup() {
		return nil
	}
	return fmt.Errorf("%s; the next reconciliation will retry the remaining cleanup", m.DiagnosticMessage())
}

// desiredTriggerReport builds the desired-trigger part of a migration report
// from the LakeFlow spec.
func desiredTriggerReport(lw *v1alpha1.LakeFlow) TriggerMigrationReport {
	class := determineTriggerClass(lw.Spec.WorkflowTrigger)
	report := TriggerMigrationReport{
		Namespace:    lw.Namespace,
		LakeFlowName: lw.Name,
		DesiredClass: class,
	}
	if class == triggerClassSchedule {
		// RenderCronWorkflow builds ObjectMeta with Name=lw.Name (not a
		// versioned name), so the canonical CronWorkflow is stable across
		// schedule edits and migrations.
		report.CanonicalCronName = lw.Name
	}
	return report
}

// pruneObsoleteCronWorkflows converges the set of controller-managed
// CronWorkflows for the LakeFlow to the desired trigger class.
//
// It is called AFTER the desired resources have been applied: a cleanup
// failure then never rolls back the newly created/updated resources, and the
// returned report lets the caller surface diagnostics and retry on the next
// reconcile.
//
// Deletion of individual resources is best-effort within the pass: one
// failure is collected and the remaining targets are still attempted. A
// List failure is returned immediately because the actual resource set cannot
// be observed.
func (r *reconcilerImpl) pruneObsoleteCronWorkflows(
	ctx context.Context,
	desiredLW *v1alpha1.LakeFlow,
	existingLW *v1alpha1.LakeFlow,
) (*TriggerMigrationReport, error) {
	report := desiredTriggerReport(desiredLW)
	if existingLW != nil && existingLW.Status.CronWorkflow != "" {
		report.PreviousCronWorkflow = existingLW.Status.CronWorkflow
	}

	// Observe the actual managed CronWorkflow set by label. This is the
	// authoritative view for duplicates/strays that status may not track
	// (concurrent edits, prior failed cleanup, manual drift).
	list := &argowfv1.CronWorkflowList{}
	listOpts := []client.ListOption{
		client.MatchingLabels{
			v1alpha1.WorkflowNameLabel: desiredLW.Name,
			v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
		},
	}
	if err := r.resourceManager.List(ctx, desiredLW.Namespace, list, listOpts...); err != nil {
		return &report, fmt.Errorf("failed to list CronWorkflows for trigger migration of %s/%s: %w",
			desiredLW.Namespace, desiredLW.Name, err)
	}

	// targetNames is the set of CronWorkflow names that must not exist after
	// this pass. A set deduplicates the cluster-listed and status-hint
	// sources.
	targetNames := make(map[string]struct{})
	for i := range list.Items {
		cron := &list.Items[i]
		report.ListedCronWorkflows = append(report.ListedCronWorkflows, cron.Name)
		if report.DesiredClass == triggerClassSchedule && cron.Name == report.CanonicalCronName {
			// The canonical desired CronWorkflow is applied by the preceding
			// apply step (create or update). Never delete it.
			continue
		}
		targetNames[cron.Name] = struct{}{}
	}
	sort.Strings(report.ListedCronWorkflows)

	// The status-tracked CronWorkflow is evidence of the previous schedule
	// trigger. When the desired class is no longer schedule it is obsolete
	// even if the label list missed it (cache lag, legacy object, list error
	// tolerance). While staying in schedule mode the status-tracked name is
	// the live cron and must never be deleted merely because it differs from
	// the canonical naming assumption; duplicate extras are handled from the
	// label list above.
	if report.DesiredClass != triggerClassSchedule && report.PreviousCronWorkflow != "" {
		targetNames[report.PreviousCronWorkflow] = struct{}{}
	}

	names := make([]string, 0, len(targetNames))
	for name := range targetNames {
		names = append(names, name)
	}
	sort.Strings(names) // deterministic diagnostics and delete ordering

	for _, name := range names {
		err := r.resourceManager.Delete(ctx, name, desiredLW.Namespace, &argowfv1.CronWorkflow{})
		if err != nil {
			if errors.IsNotFound(err) {
				// Already removed (e.g. a concurrent reconciler or manual
				// deletion): convergence is achieved for this target.
				report.DeletedCronWorkflows = append(report.DeletedCronWorkflows, name)
				logger.Info("Obsolete CronWorkflow already absent during migration cleanup",
					"cronWorkflow", name, "lakeflow", desiredLW.Name, "namespace", desiredLW.Namespace)
				continue
			}
			report.CleanupFailures = append(report.CleanupFailures, cronCleanupFailure{
				Name:      name,
				Namespace: desiredLW.Namespace,
				Err:       err,
			})
			logger.Error(err, "Failed to delete obsolete CronWorkflow during trigger migration",
				"cronWorkflow", name, "lakeflow", desiredLW.Name, "namespace", desiredLW.Namespace)
			continue
		}

		report.DeletedCronWorkflows = append(report.DeletedCronWorkflows, name)
		logger.Info("Deleted obsolete CronWorkflow after trigger migration",
			"cronWorkflow", name,
			"lakeflow", desiredLW.Name,
			"namespace", desiredLW.Namespace,
			"desiredTriggerClass", report.DesiredClass)
	}
	sort.Strings(report.DeletedCronWorkflows)

	if report.PendingCleanup() {
		logger.Error(report.cleanupError(), "Trigger migration cleanup has pending failures",
			"lakeflow", desiredLW.Name, "namespace", desiredLW.Namespace)
	}

	return &report, report.cleanupError()
}

// hasTriggerResourceDrift reports whether the actual labeled CronWorkflow
// set for lw disagrees with the desired trigger class. It is used on the
// generation-unchanged path so a failed/interrupted migration or a stray
// duplicate self-heals without waiting for another spec edit.
func (r *reconcilerImpl) hasTriggerResourceDrift(ctx context.Context, lw *v1alpha1.LakeFlow) (bool, error) {
	desired := desiredTriggerReport(lw)

	list := &argowfv1.CronWorkflowList{}
	listOpts := []client.ListOption{
		client.MatchingLabels{
			v1alpha1.WorkflowNameLabel: lw.Name,
			v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
		},
	}
	if err := r.resourceManager.List(ctx, lw.Namespace, list, listOpts...); err != nil {
		return false, fmt.Errorf("failed to list CronWorkflows for trigger drift check of %s/%s: %w",
			lw.Namespace, lw.Name, err)
	}

	hasCanonical := false
	for i := range list.Items {
		cron := &list.Items[i]
		if desired.DesiredClass == triggerClassSchedule {
			if cron.Name == desired.CanonicalCronName {
				hasCanonical = true
				continue
			}
			// Any other labeled CronWorkflow is a stale duplicate.
			logger.Info("Trigger drift: duplicate CronWorkflow detected",
				"cronWorkflow", cron.Name, "canonical", desired.CanonicalCronName, "lakeflow", lw.Name)
			return true, nil
		}
		// Non-schedule desired class: any managed CronWorkflow is obsolete.
		logger.Info("Trigger drift: CronWorkflow exists for non-schedule trigger",
			"cronWorkflow", cron.Name, "desiredClass", desired.DesiredClass, "lakeflow", lw.Name)
		return true, nil
	}

	if desired.DesiredClass == triggerClassSchedule && !hasCanonical {
		logger.Info("Trigger drift: canonical CronWorkflow missing for schedule trigger",
			"canonical", desired.CanonicalCronName, "lakeflow", lw.Name)
		return true, nil
	}
	return false, nil
}
