package status

import (
	corev1 "k8s.io/api/core/v1"

	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/reconciler"
)

// Trigger-migration condition reasons. They live here (rather than in the
// api/v1alpha1 enum) because they describe the operator's reconciliation
// outcome, not the CRD contract.
const (
	// ReasonTriggerMigrationConverged means the underlying trigger resource
	// set matches the latest LakeFlow spec.
	ReasonTriggerMigrationConverged = "TriggerMigrationConverged"
	// ReasonTriggerMigrationCleanupFailed means one or more obsolete trigger
	// resources could not be deleted; the condition message carries the
	// per-resource diagnostics and the next reconciliation retries.
	ReasonTriggerMigrationCleanupFailed = "TriggerMigrationCleanupFailed"
)

// updateTriggerMigrationCondition records the trigger-migration convergence
// report on the LakeFlow status conditions. It is the durable, user-visible
// diagnostic channel for cleanup failures (alongside the
// ArgoResourceCreated=False condition and Kubernetes events).
//
// A nil report means the reconciliation did not run migration convergence
// (e.g. a pure no-change loop that never entered updateResources) and the
// existing condition set is left untouched.
func updateTriggerMigrationCondition(lw *v1alpha1.LakeFlow, report *reconciler.TriggerMigrationReport) {
	if lw == nil || report == nil {
		return
	}

	conditionType := string(v1alpha1.ConditionTypeTriggerMigration)

	if report.PendingCleanup() {
		updateCondition(lw, conditionType, corev1.ConditionFalse,
			ReasonTriggerMigrationCleanupFailed, report.DiagnosticMessage())
		return
	}

	updateCondition(lw, conditionType, corev1.ConditionTrue,
		ReasonTriggerMigrationConverged, report.ConvergedMessage())
	alignStatusTriggerReferences(lw, report)
}

// alignStatusTriggerReferences keeps the durable status trigger references in
// sync with a CONVERGED migration report. The normal Created/Updated outcome
// path already rewrites these via updateStatusReferences; this alignment
// covers the retry edge where the post-failure pass applies identical
// resources and the resource processor reports NoChange (so ResourceNames is
// empty and the reference rewrite would otherwise be skipped), leaving
// status.cronWorkflow pointing at a CronWorkflow that was just deleted.
//
// The report's CanonicalCronName is non-empty exactly for the schedule class
// (the class enum itself is internal to pkg/reconciler), which keeps this
// package decoupled from that unexported type.
func alignStatusTriggerReferences(lw *v1alpha1.LakeFlow, report *reconciler.TriggerMigrationReport) {
	if report.CanonicalCronName != "" {
		if lw.Status.CronWorkflow != report.CanonicalCronName {
			lw.Status.CronWorkflow = report.CanonicalCronName
		}
		// A schedule trigger owns the CronWorkflow reference; a stale direct
		// Workflow reference must not linger alongside it.
		lw.Status.WorkflowName = ""
		return
	}
	// Dependency/immediate desired classes have no operator-managed
	// CronWorkflow. Clear the migrated-away reference so status reflects the
	// new resource set. The dependency WorkflowName observed from lake-watcher
	// executions is maintained by ObserveExecution and is intentionally not
	// touched here.
	if lw.Status.CronWorkflow != "" {
		lw.Status.CronWorkflow = ""
	}
}
