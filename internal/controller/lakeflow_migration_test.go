package controller

import (
	"context"
	"fmt"
	"testing"
	"time"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/adapter"
	"github.com/pzhenzhou/lakeflow-controller/pkg/cloudprofile"
	"github.com/pzhenzhou/lakeflow-controller/pkg/reconciler"
	"github.com/pzhenzhou/lakeflow-controller/pkg/status"
	"github.com/pzhenzhou/lakeflow-controller/pkg/validation"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// migCtrlArgoFake is a minimal ArgoResourceClient for the controller-level
// migration recovery test. The Reconcile loop is driven sequentially here, so
// no internal locking is needed.
type migCtrlArgoFake struct {
	templates  map[string]*argowfv1.WorkflowTemplate
	crons      map[string]*argowfv1.CronWorkflow
	workflows  map[string]*argowfv1.Workflow
	deleteHook func(kind, ns, name string) error
}

func newMigCtrlArgoFake() *migCtrlArgoFake {
	return &migCtrlArgoFake{
		templates: map[string]*argowfv1.WorkflowTemplate{},
		crons:     map[string]*argowfv1.CronWorkflow{},
		workflows: map[string]*argowfv1.Workflow{},
	}
}

func migCtrlKey(ns, name string) string { return ns + "/" + name }

func (f *migCtrlArgoFake) Create(_ context.Context, obj client.Object) error {
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		f.templates[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	case *argowfv1.CronWorkflow:
		f.crons[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	case *argowfv1.Workflow:
		f.workflows[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	default:
		return fmt.Errorf("unsupported %T", obj)
	}
	return nil
}

func (f *migCtrlArgoFake) Get(_ context.Context, name, namespace string, obj client.Object) error {
	k := migCtrlKey(namespace, name)
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		if s, ok := f.templates[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "workflowtemplates"}, name)
	case *argowfv1.CronWorkflow:
		if s, ok := f.crons[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "cronworkflows"}, name)
	case *argowfv1.Workflow:
		if s, ok := f.workflows[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(schema.GroupResource{Group: "argoproj.io", Resource: "workflows"}, name)
	}
	return fmt.Errorf("unsupported %T", obj)
}

func (f *migCtrlArgoFake) List(_ context.Context, namespace string, obj client.ObjectList, opts ...client.ListOption) error {
	lo := &client.ListOptions{}
	for _, opt := range opts {
		opt.ApplyToList(lo)
	}
	sel := lo.LabelSelector
	if sel == nil {
		sel = labels.Everything()
	}
	ns := namespace
	if lo.Namespace != "" {
		ns = lo.Namespace
	}
	match := func(lb map[string]string) bool { return sel.Matches(labels.Set(lb)) }
	switch l := obj.(type) {
	case *argowfv1.WorkflowTemplateList:
		for _, wt := range f.templates {
			if wt.Namespace == ns && match(wt.Labels) {
				l.Items = append(l.Items, *wt.DeepCopy())
			}
		}
	case *argowfv1.CronWorkflowList:
		for _, cw := range f.crons {
			if cw.Namespace == ns && match(cw.Labels) {
				l.Items = append(l.Items, *cw.DeepCopy())
			}
		}
	case *argowfv1.WorkflowList:
		for _, wf := range f.workflows {
			if wf.Namespace == ns && match(wf.Labels) {
				l.Items = append(l.Items, *wf.DeepCopy())
			}
		}
	}
	return nil
}

func (f *migCtrlArgoFake) Update(_ context.Context, obj client.Object) error {
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		f.templates[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	case *argowfv1.CronWorkflow:
		f.crons[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	case *argowfv1.Workflow:
		f.workflows[migCtrlKey(o.Namespace, o.Name)] = o.DeepCopy()
	}
	return nil
}

func (f *migCtrlArgoFake) Delete(_ context.Context, name, namespace string, obj client.Object) error {
	kind := "CronWorkflow"
	switch obj.(type) {
	case *argowfv1.WorkflowTemplate:
		kind = "WorkflowTemplate"
	case *argowfv1.Workflow:
		kind = "Workflow"
	}
	if f.deleteHook != nil {
		if err := f.deleteHook(kind, namespace, name); err != nil {
			return err
		}
	}
	k := migCtrlKey(namespace, name)
	switch obj.(type) {
	case *argowfv1.WorkflowTemplate:
		delete(f.templates, k)
	case *argowfv1.CronWorkflow:
		delete(f.crons, k)
	case *argowfv1.Workflow:
		delete(f.workflows, k)
	}
	return nil
}

func (f *migCtrlArgoFake) CreateOrUpdate(ctx context.Context, obj client.Object) error {
	return f.Create(ctx, obj)
}

func (f *migCtrlArgoFake) Patch(_ context.Context, _, _ string, _ client.Object, _ []byte, _ types.PatchType) error {
	return nil
}

// findCondition returns the condition with the given type from a LakeFlow.
func findCondition(lw *v1alpha1.LakeFlow, typ string) *v1alpha1.LakeFlowCondition {
	for i := range lw.Status.Conditions {
		if lw.Status.Conditions[i].Type == typ {
			return &lw.Status.Conditions[i]
		}
	}
	return nil
}

// TestControllerMigrationCleanupFailurePersistsDiagnosticAndRecovers drives the
// real LakeFlowController.Reconcile (with the real status manager and
// reconciler) through the A3 scenario: CronWorkflow deletion fails on the
// first pass, status must carry a diagnosable TriggerMigration condition while
// the new template stays in place; the next Reconcile after recovery converges
// and status reflects the dependency trigger set.
func TestControllerMigrationCleanupFailurePersistsDiagnosticAndRecovers(t *testing.T) {
	ctx := context.Background()
	const name, ns = "mig-ctrl-recover", "default"
	sentinel := fmt.Errorf("simulated apiserver delete timeout")

	scheme := rerunTestScheme(t)
	lw := &v1alpha1.LakeFlow{
		TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "LakeFlow"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID("uid-" + name),
		},
		Spec: v1alpha1.LakeFlowSpec{
			// Start from a scheduled spec; the test updates the stored object
			// to dependency before the first Reconcile (user edit).
			WorkflowTrigger: v1alpha1.Trigger{Schedule: v1alpha1.ScheduleTrigger{Cron: "0 * * * *"}},
			Tasks: []v1alpha1.Task{{
				Name:     "echo-task",
				Executor: v1alpha1.TaskExecutorBash,
				TaskSpec: v1alpha1.TaskSpec{CommandExecutorSpec: &v1alpha1.CommandExecutorSpec{
					Image:      "bash:5",
					InlineMode: &v1alpha1.InlineMode{Command: []string{"/bin/bash", "-c", "echo hi"}},
				}},
			}},
		},
		Status: v1alpha1.LakeFlowStatus{
			WorkflowTemplate:   name + "-template-1700000000",
			CronWorkflow:       name,
			ObservedGeneration: 1,
		},
	}

	k8c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(lw).
		// The LakeFlow CRD enables the status subresource; the fake client
		// must be told so Status().Update (used by WorkflowStatusManager.Persist)
		// is accepted instead of returning NotFound.
		WithStatusSubresource(&v1alpha1.LakeFlow{}).
		Build()
	argo := newMigCtrlArgoFake()
	argo.templates[migCtrlKey(ns, name+"-template-1700000000")] = &argowfv1.WorkflowTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-template-1700000000", Namespace: ns, Labels: map[string]string{
			v1alpha1.WorkflowNameLabel: name, v1alpha1.ManagedByLabel: v1alpha1.ManagerByValue,
		}},
	}
	argo.crons[migCtrlKey(ns, name)] = &argowfv1.CronWorkflow{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{
			v1alpha1.WorkflowNameLabel: name, v1alpha1.ManagedByLabel: v1alpha1.ManagerByValue,
		}},
		Spec: argowfv1.CronWorkflowSpec{
			Schedules: []string{"0 * * * *"},
			WorkflowSpec: argowfv1.WorkflowSpec{WorkflowTemplateRef: &argowfv1.WorkflowTemplateRef{
				Name: name + "-template-1700000000",
			}},
		},
	}
	argo.deleteHook = func(kind, _, _ string) error {
		if kind == "CronWorkflow" {
			return sentinel
		}
		return nil
	}

	profile, err := cloudprofile.Builtin(cloudprofile.ProviderAliyun)
	require.NoError(t, err)
	converter := adapter.NewWorkflowConverterWithClock(profile, func() time.Time {
		return time.Unix(1700000100, 0) // fixed: deterministic template name across retries
	})

	rec := &LakeFlowController{
		Client:            k8c,
		Scheme:            scheme,
		ResourceManager:   argo,
		WorkflowConverter: converter,
		ValidationManager: validation.NewManager(),
		RerunManager:      &fakeRerunManager{},
		EventRecorder:     record.NewFakeRecorder(64),
		reconciler:        reconciler.NewLakeFlowReconciler(argo, converter, nil, k8c, nil),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Name: name, Namespace: ns}}

	// User edits schedule -> dependency (generation bumps).
	var stored v1alpha1.LakeFlow
	require.NoError(t, k8c.Get(ctx, client.ObjectKey{Name: name, Namespace: ns}, &stored))
	stored.Generation = 2
	stored.Spec.WorkflowTrigger = v1alpha1.Trigger{Depend: v1alpha1.DependTrigger{
		Workflows: []v1alpha1.Upstream{{Name: "upstream-a", Namespace: ns}},
	}}
	require.NoError(t, k8c.Update(ctx, &stored))

	// First reconcile: cleanup fails; Reconcile returns the error after
	// persisting status diagnostics.
	_, err = rec.Reconcile(ctx, req)
	require.Error(t, err)

	var afterFirst v1alpha1.LakeFlow
	require.NoError(t, k8c.Get(ctx, client.ObjectKey{Name: name, Namespace: ns}, &afterFirst))
	migCond := findCondition(&afterFirst, string(v1alpha1.ConditionTypeTriggerMigration))
	require.NotNil(t, migCond, "TriggerMigration condition must be persisted")
	assert.Equal(t, corev1.ConditionFalse, migCond.Status)
	assert.Equal(t, status.ReasonTriggerMigrationCleanupFailed, migCond.Reason)
	assert.Contains(t, migCond.Message, name)
	assert.Contains(t, migCond.Message, sentinel.Error())
	argoCond := findCondition(&afterFirst, string(v1alpha1.ConditionTypeArgoResourceCreated))
	require.NotNil(t, argoCond)
	assert.Equal(t, corev1.ConditionFalse, argoCond.Status)

	// Newly created template must remain (no rollback); old cron remains too.
	assert.Contains(t, argo.templates, migCtrlKey(ns, name+"-template-1700000100"))
	assert.Contains(t, argo.crons, migCtrlKey(ns, name))

	// Recovery: deletion succeeds; next reconcile converges.
	argo.deleteHook = nil
	_, err = rec.Reconcile(ctx, req)
	require.NoError(t, err, "second reconcile must converge after cleanup recovers")

	var afterSecond v1alpha1.LakeFlow
	require.NoError(t, k8c.Get(ctx, client.ObjectKey{Name: name, Namespace: ns}, &afterSecond))
	migCond2 := findCondition(&afterSecond, string(v1alpha1.ConditionTypeTriggerMigration))
	require.NotNil(t, migCond2)
	assert.Equal(t, corev1.ConditionTrue, migCond2.Status)
	assert.Equal(t, status.ReasonTriggerMigrationConverged, migCond2.Reason)
	assert.Empty(t, afterSecond.Status.CronWorkflow, "status must reflect the dependency trigger set")
	assert.Equal(t, int64(2), afterSecond.Status.ObservedGeneration)
	assert.NotContains(t, argo.crons, migCtrlKey(ns, name), "old CronWorkflow must be gone")
}
