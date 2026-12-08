package reconciler

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	argowfv1 "github.com/argoproj/argo-workflows/v3/pkg/apis/workflow/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/api/v1alpha1"
	"github.com/pzhenzhou/lakeflow-controller/pkg/adapter"
	"github.com/pzhenzhou/lakeflow-controller/pkg/adapter/argoclient"
	"github.com/pzhenzhou/lakeflow-controller/pkg/cloudprofile"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// ---------------------------------------------------------------------------
// Stateful, concurrency-safe ArgoResourceClient fake for migration tests.
// It implements the full argoclient.ArgoResourceClient interface and models
// the in-cluster Argo object store with label-selector List semantics.
// ---------------------------------------------------------------------------

type convDeleteCall struct {
	kind      string
	name      string
	namespace string
}

type convergenceArgoFake struct {
	mu          sync.Mutex
	templates   map[string]*argowfv1.WorkflowTemplate
	crons       map[string]*argowfv1.CronWorkflow
	workflows   map[string]*argowfv1.Workflow
	deleteCalls []convDeleteCall
	deleteHook  func(kind, namespace, name string) error
	seq         int
	peakCrons   int
}

func newConvergenceArgoFake() *convergenceArgoFake {
	return &convergenceArgoFake{
		templates: map[string]*argowfv1.WorkflowTemplate{},
		crons:     map[string]*argowfv1.CronWorkflow{},
		workflows: map[string]*argowfv1.Workflow{},
	}
}

func convKey(ns, name string) string { return ns + "/" + name }

func convGR(groupResource, resource string) schema.GroupResource {
	return schema.GroupResource{Group: groupResource, Resource: resource}
}

func (f *convergenceArgoFake) Create(_ context.Context, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		if o.UID == "" {
			f.seq++
			o.UID = types.UID(fmt.Sprintf("uid-wt-%d", f.seq))
		}
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.templates[k]; ok {
			return apierrors.NewAlreadyExists(convGR("argoproj.io", "workflowtemplates"), o.Name)
		}
		f.templates[k] = o.DeepCopy()
	case *argowfv1.CronWorkflow:
		if o.UID == "" {
			f.seq++
			o.UID = types.UID(fmt.Sprintf("uid-cw-%d", f.seq))
		}
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.crons[k]; ok {
			return apierrors.NewAlreadyExists(convGR("argoproj.io", "cronworkflows"), o.Name)
		}
		f.crons[k] = o.DeepCopy()
		if len(f.crons) > f.peakCrons {
			f.peakCrons = len(f.crons)
		}
	case *argowfv1.Workflow:
		if o.Name == "" && o.GenerateName != "" {
			f.seq++
			o.Name = fmt.Sprintf("%s%d", o.GenerateName, f.seq)
		}
		if o.UID == "" {
			f.seq++
			o.UID = types.UID(fmt.Sprintf("uid-wf-%d", f.seq))
		}
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.workflows[k]; ok {
			return apierrors.NewAlreadyExists(convGR("argoproj.io", "workflows"), o.Name)
		}
		f.workflows[k] = o.DeepCopy()
	default:
		return fmt.Errorf("convergence fake: unsupported object type %T", obj)
	}
	return nil
}

func (f *convergenceArgoFake) Get(_ context.Context, name, namespace string, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := convKey(namespace, name)
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		if s, ok := f.templates[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(convGR("argoproj.io", "workflowtemplates"), name)
	case *argowfv1.CronWorkflow:
		if s, ok := f.crons[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(convGR("argoproj.io", "cronworkflows"), name)
	case *argowfv1.Workflow:
		if s, ok := f.workflows[k]; ok {
			s.DeepCopyInto(o)
			return nil
		}
		return apierrors.NewNotFound(convGR("argoproj.io", "workflows"), name)
	default:
		return fmt.Errorf("convergence fake: unsupported object type %T", obj)
	}
}

func (f *convergenceArgoFake) List(_ context.Context, namespace string, obj client.ObjectList, opts ...client.ListOption) error {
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

	f.mu.Lock()
	defer f.mu.Unlock()
	switch l := obj.(type) {
	case *argowfv1.WorkflowTemplateList:
		for _, wt := range f.templates {
			if wt.Namespace != ns || !sel.Matches(labels.Set(wt.Labels)) {
				continue
			}
			l.Items = append(l.Items, *wt.DeepCopy())
		}
	case *argowfv1.CronWorkflowList:
		for _, cw := range f.crons {
			if cw.Namespace != ns || !sel.Matches(labels.Set(cw.Labels)) {
				continue
			}
			l.Items = append(l.Items, *cw.DeepCopy())
		}
	case *argowfv1.WorkflowList:
		for _, wf := range f.workflows {
			if wf.Namespace != ns || !sel.Matches(labels.Set(wf.Labels)) {
				continue
			}
			l.Items = append(l.Items, *wf.DeepCopy())
		}
	default:
		return fmt.Errorf("convergence fake: unsupported list type %T", obj)
	}
	return nil
}

func (f *convergenceArgoFake) Update(_ context.Context, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch o := obj.(type) {
	case *argowfv1.WorkflowTemplate:
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.templates[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "workflowtemplates"), o.Name)
		}
		f.templates[k] = o.DeepCopy()
	case *argowfv1.CronWorkflow:
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.crons[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "cronworkflows"), o.Name)
		}
		f.crons[k] = o.DeepCopy()
	case *argowfv1.Workflow:
		k := convKey(o.Namespace, o.Name)
		if _, ok := f.workflows[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "workflows"), o.Name)
		}
		f.workflows[k] = o.DeepCopy()
	default:
		return fmt.Errorf("convergence fake: unsupported object type %T", obj)
	}
	return nil
}

func (f *convergenceArgoFake) Delete(_ context.Context, name, namespace string, obj client.Object) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	kind := "unknown"
	switch obj.(type) {
	case *argowfv1.WorkflowTemplate:
		kind = "WorkflowTemplate"
	case *argowfv1.CronWorkflow:
		kind = "CronWorkflow"
	case *argowfv1.Workflow:
		kind = "Workflow"
	}
	f.deleteCalls = append(f.deleteCalls, convDeleteCall{kind: kind, name: name, namespace: namespace})
	if f.deleteHook != nil {
		if err := f.deleteHook(kind, namespace, name); err != nil {
			return err
		}
	}
	k := convKey(namespace, name)
	switch obj.(type) {
	case *argowfv1.WorkflowTemplate:
		if _, ok := f.templates[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "workflowtemplates"), name)
		}
		delete(f.templates, k)
	case *argowfv1.CronWorkflow:
		if _, ok := f.crons[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "cronworkflows"), name)
		}
		delete(f.crons, k)
	case *argowfv1.Workflow:
		if _, ok := f.workflows[k]; !ok {
			return apierrors.NewNotFound(convGR("argoproj.io", "workflows"), name)
		}
		delete(f.workflows, k)
	}
	return nil
}

func (f *convergenceArgoFake) CreateOrUpdate(_ context.Context, obj client.Object) error {
	return f.Create(context.Background(), obj)
}

func (f *convergenceArgoFake) Patch(_ context.Context, _ string, _ string, _ client.Object, _ []byte, _ types.PatchType) error {
	return nil
}

// --- test inspection helpers ---

func (f *convergenceArgoFake) cronNames(ns string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for k := range f.crons {
		if strings.HasPrefix(k, ns+"/") {
			out = append(out, f.crons[k].Name)
		}
	}
	sort.Strings(out)
	return out
}

func (f *convergenceArgoFake) templateNames(ns string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for k := range f.templates {
		if strings.HasPrefix(k, ns+"/") {
			out = append(out, f.templates[k].Name)
		}
	}
	sort.Strings(out)
	return out
}

func (f *convergenceArgoFake) cronSpec(ns, name string) *argowfv1.CronWorkflow {
	f.mu.Lock()
	defer f.mu.Unlock()
	if c, ok := f.crons[convKey(ns, name)]; ok {
		return c.DeepCopy()
	}
	return nil
}

func (f *convergenceArgoFake) deleteCallNames(kind string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, c := range f.deleteCalls {
		if c.kind == kind {
			out = append(out, c.name)
		}
	}
	return out
}

func (f *convergenceArgoFake) peakCronCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.crons) > f.peakCrons {
		f.peakCrons = len(f.crons)
	}
	return f.peakCrons
}

func (f *convergenceArgoFake) seedCron(cw *argowfv1.CronWorkflow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.crons[convKey(cw.Namespace, cw.Name)] = cw.DeepCopy()
	if len(f.crons) > f.peakCrons {
		f.peakCrons = len(f.crons)
	}
}

func (f *convergenceArgoFake) seedTemplate(wt *argowfv1.WorkflowTemplate) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.templates[convKey(wt.Namespace, wt.Name)] = wt.DeepCopy()
}

func (f *convergenceArgoFake) seedWorkflow(wf *argowfv1.Workflow) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.workflows[convKey(wf.Namespace, wf.Name)] = wf.DeepCopy()
}

// ---------------------------------------------------------------------------
// Harness / builders
// ---------------------------------------------------------------------------

func convergenceTestScheme(t require.TestingT) *runtime.Scheme {
	s := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(s))
	require.NoError(t, v1alpha1.AddToScheme(s))
	require.NoError(t, argowfv1.AddToScheme(s))
	return s
}

func newConvergenceReconciler(t require.TestingT, argo *convergenceArgoFake, lw *v1alpha1.LakeFlow, now func() time.Time) *reconcilerImpl {
	k8c := fake.NewClientBuilder().WithScheme(convergenceTestScheme(t)).WithObjects(lw).Build()
	profile, err := cloudprofile.Builtin(cloudprofile.ProviderAliyun)
	require.NoError(t, err)
	var converter adapter.WorkflowConverter
	if now != nil {
		converter = adapter.NewWorkflowConverterWithClock(profile, now)
	} else {
		converter = adapter.NewWorkflowConverter(profile)
	}
	proc := NewLakeFlowReconciler(argo, converter, nil, k8c, nil)
	return proc.(*reconcilerImpl)
}

// convBashTask returns one valid inline bash task so conversion exercises the
// real production adapter (not a same-package stub).
func convBashTask() v1alpha1.Task {
	return v1alpha1.Task{
		Name:     "echo-task",
		Executor: v1alpha1.TaskExecutorBash,
		TaskSpec: v1alpha1.TaskSpec{
			CommandExecutorSpec: &v1alpha1.CommandExecutorSpec{
				Image: "bash:5",
				InlineMode: &v1alpha1.InlineMode{
					Command: []string{"/bin/bash", "-c", "echo hello"},
				},
			},
		},
	}
}

func convLakeFlow(name, ns string) *v1alpha1.LakeFlow {
	return &v1alpha1.LakeFlow{
		TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "LakeFlow"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID("uid-lf-" + name),
			Labels:    map[string]string{},
		},
		Spec: v1alpha1.LakeFlowSpec{
			Tasks: []v1alpha1.Task{convBashTask()},
		},
	}
}

func convLabels(name string) map[string]string {
	return map[string]string{
		v1alpha1.WorkflowNameLabel: name,
		v1alpha1.ManagedByLabel:    v1alpha1.ManagerByValue,
	}
}

func convSeedTemplate(lfName, templateName, ns, ts string, extraLabels map[string]string) *argowfv1.WorkflowTemplate {
	labels := convLabels(lfName)
	labels[v1alpha1.WorkflowTemplateTimestampLabel] = ts
	for k, v := range extraLabels {
		labels[k] = v
	}
	return &argowfv1.WorkflowTemplate{
		ObjectMeta: metav1.ObjectMeta{Name: templateName, Namespace: ns, Labels: labels},
		Spec:       argowfv1.WorkflowSpec{Entrypoint: templateName + "-main"},
	}
}

func convSeedCron(name, ns, templateName string) *argowfv1.CronWorkflow {
	return &argowfv1.CronWorkflow{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: convLabels(name)},
		Spec: argowfv1.CronWorkflowSpec{
			Schedules: []string{"0 * * * *"},
			WorkflowSpec: argowfv1.WorkflowSpec{
				WorkflowTemplateRef: &argowfv1.WorkflowTemplateRef{Name: templateName},
			},
		},
	}
}

// convApplyStatus mirrors the reference/observedGeneration writes performed by
// pkg/status.UpdateReconciliationStatus so sequential Process calls see the
// same lagging-then-observed status a real controller loop would persist.
func convApplyStatus(lw *v1alpha1.LakeFlow, res *ReconcileResult) {
	if lw == nil || res == nil {
		return
	}
	if lw.Spec.WorkflowTrigger.Schedule.Cron != "" {
		lw.Status.WorkflowName = ""
	} else {
		lw.Status.CronWorkflow = ""
		if len(lw.Spec.WorkflowTrigger.Depend.Workflows) > 0 {
			lw.Status.WorkflowName = ""
		}
	}
	for typeName, resourceName := range res.ResourceNames {
		if resourceName == "" || resourceName == "<unnamed>" {
			continue
		}
		switch {
		case strings.EqualFold(typeName, "WorkflowTemplate"):
			lw.Status.WorkflowTemplate = resourceName
		case strings.EqualFold(typeName, "CronWorkflow"):
			lw.Status.CronWorkflow = resourceName
			lw.Status.WorkflowName = ""
		case strings.EqualFold(typeName, "Workflow"):
			lw.Status.WorkflowName = resourceName
			lw.Status.CronWorkflow = ""
		}
	}
	if res.Action != ReconcileActionError {
		lw.Status.ObservedGeneration = lw.Generation
	}
}

func convSteppingClock(start int64) func() time.Time {
	var clk int64 = start
	return func() time.Time {
		n := atomic.AddInt64(&clk, 1)
		return time.Unix(n, 0)
	}
}

// ---------------------------------------------------------------------------
// A1: schedule -> dependency deletes the old CronWorkflow and the new spec
// (template-only) is in place.
// ---------------------------------------------------------------------------

func TestConvA1_ScheduleToDependencyConverges(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a1", "default"

	lw := convLakeFlow(name, ns)
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "upstream-a", Namespace: ns}}
	lw.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate:   name + "-template-1700000000",
		CronWorkflow:       name,
		ObservedGeneration: 1,
	}

	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", ns, "1700000000", nil))
	argo.seedCron(convSeedCron(name, ns, name+"-template-1700000000"))

	r := newConvergenceReconciler(t, argo, lw, func() time.Time { return time.Unix(1700000100, 0) })

	res, err := r.Process(ctx, lw)
	require.NoError(t, err)
	require.NotNil(t, res)
	require.NotNil(t, res.Migration)
	assert.False(t, res.Migration.PendingCleanup())
	assert.Contains(t, res.Migration.DeletedCronWorkflows, name)

	assert.Empty(t, argo.cronNames(ns), "old CronWorkflow must be deleted after schedule->dependency")
	assert.NotNil(t, argo.templateNames(ns))
	assert.Contains(t, argo.templateNames(ns), name+"-template-1700000100", "new versioned template must be created")
	assert.Contains(t, argo.deleteCallNames("CronWorkflow"), name)
}

// ---------------------------------------------------------------------------
// A2: dependency -> schedule creates the canonical CronWorkflow and reports
// its name for status.
// ---------------------------------------------------------------------------

func TestConvA2_DependencyToScheduleCreatesCron(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a2", "default"

	lw := convLakeFlow(name, ns)
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Schedule.Cron = "*/5 * * * *"
	lw.Spec.WorkflowTrigger.Schedule.Timezone = "UTC"
	lw.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate:   name + "-template-1700000000",
		CronWorkflow:       "",
		ObservedGeneration: 1,
	}

	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", ns, "1700000000", nil))

	r := newConvergenceReconciler(t, argo, lw, func() time.Time { return time.Unix(1700000100, 0) })

	res, err := r.Process(ctx, lw)
	require.NoError(t, err)
	require.NotNil(t, res.Migration)
	assert.False(t, res.Migration.PendingCleanup())

	cron := argo.cronSpec(ns, name)
	require.NotNil(t, cron, "canonical CronWorkflow must be created when entering schedule mode")
	assert.Equal(t, []string{"*/5 * * * *"}, cron.Spec.Schedules)
	assert.Equal(t, "UTC", cron.Spec.Timezone)
	require.NotNil(t, cron.Spec.WorkflowSpec.WorkflowTemplateRef)
	assert.Equal(t, name+"-template-1700000100", cron.Spec.WorkflowSpec.WorkflowTemplateRef.Name)
	assert.Equal(t, name, res.ResourceNames["CronWorkflow"], "result must carry CronWorkflow name for status")
	assert.Contains(t, res.Migration.ConvergedMessage(), "schedule")
}

// ---------------------------------------------------------------------------
// A3: cleanup failure is diagnosable, new resources are not rolled back, and
// the next reconciliation retries and converges.
// ---------------------------------------------------------------------------

func TestConvA3_CleanupFailureDiagnosticAndRetry(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a3", "default"
	sentinel := fmt.Errorf("simulated cron deletion timeout")
	var deleteAttempts int32

	lw := convLakeFlow(name, ns)
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "upstream-a", Namespace: ns}}
	lw.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate:   name + "-template-1700000000",
		CronWorkflow:       name,
		ObservedGeneration: 1,
	}

	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", ns, "1700000000", nil))
	argo.seedCron(convSeedCron(name, ns, name+"-template-1700000000"))
	argo.deleteHook = func(kind, _, _ string) error {
		if kind != "CronWorkflow" {
			return nil
		}
		if atomic.AddInt32(&deleteAttempts, 1) == 1 {
			return sentinel
		}
		return nil
	}

	// Fixed clock so the retry pass renders the same template name; the pass
	// still re-applies idempotently and retries the deletion.
	clock := func() time.Time { return time.Unix(1700000100, 0) }
	r := newConvergenceReconciler(t, argo, lw, clock)

	// First pass: cleanup fails.
	res1, err1 := r.Process(ctx, lw)
	require.Error(t, err1, "cleanup failure must be returned so the controller requeues")
	require.NotNil(t, res1)
	assert.Equal(t, ReconcileActionError, res1.Action)
	require.NotNil(t, res1.Migration)
	assert.True(t, res1.Migration.PendingCleanup(), "report must carry the pending cleanup failure")
	msg := res1.Migration.DiagnosticMessage()
	assert.Contains(t, msg, name)
	assert.Contains(t, msg, sentinel.Error())

	// The successfully created new template must still exist (no rollback).
	assert.Contains(t, argo.templateNames(ns), name+"-template-1700000100")
	// The old CronWorkflow is still present because its deletion failed.
	assert.NotNil(t, argo.cronSpec(ns, name))

	// Second pass: deletion succeeds; reconciliation converges.
	res2, err2 := r.Process(ctx, lw)
	require.NoError(t, err2, "next reconciliation must converge after the transient failure clears")
	require.NotNil(t, res2.Migration)
	assert.False(t, res2.Migration.PendingCleanup())
	assert.Contains(t, res2.Migration.DeletedCronWorkflows, name)
	assert.Nil(t, argo.cronSpec(ns, name), "obsolete CronWorkflow must be removed on retry")
	assert.GreaterOrEqual(t, atomic.LoadInt32(&deleteAttempts), int32(2))
}

// ---------------------------------------------------------------------------
// A4: 20 rapid sequential edits drive the resource set to the last spec and
// keep the template count at/below the cap. Two final trigger classes.
// ---------------------------------------------------------------------------

func TestConvA4_TwentyRapidEditsEndsSchedule(t *testing.T) {
	testConvTwentyEdits(t, true)
}

func TestConvA4_TwentyRapidEditsEndsDependency(t *testing.T) {
	testConvTwentyEdits(t, false)
}

func testConvTwentyEdits(t *testing.T, endSchedule bool) {
	t.Helper()
	ctx := context.Background()
	const name, ns = "conv-a4", "default"

	lw := convLakeFlow(name, ns)
	lw.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate: name + "-template-1700000000",
		CronWorkflow:     name,
	}
	// Edit sequence: dependency on even indices (except the final edit when
	// the test ends on schedule), schedule otherwise.
	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", ns, "1700000000", nil))
	argo.seedCron(convSeedCron(name, ns, name+"-template-1700000000"))

	r := newConvergenceReconciler(t, argo, lw, convSteppingClock(1700000000))

	const edits = 20
	for i := 1; i <= edits; i++ {
		lw.Generation = int64(i)
		isDependency := i%2 == 0
		if i == edits && endSchedule {
			isDependency = false
		}
		lw.Spec.WorkflowTrigger = v1alpha1.Trigger{}
		// Vary the task command so every edit is a real spec change.
		lw.Spec.Tasks[0].TaskSpec.CommandExecutorSpec.InlineMode.Command = []string{
			"/bin/bash", "-c", fmt.Sprintf("echo edit-%d", i),
		}
		if isDependency {
			lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: fmt.Sprintf("up-%d", i), Namespace: ns}}
		} else {
			lw.Spec.WorkflowTrigger.Schedule.Cron = fmt.Sprintf("*/%d * * * *", 1+(i%5))
		}

		// Persist the new spec with the previous cycle's status lagging behind,
		// exactly as the API server presents a rapid edit to the controller.
		require.NoError(t, r.k8Client.Update(ctx, lw))

		res, err := r.Process(ctx, lw)
		require.NoError(t, err, "edit %d must reconcile: %v", i, err)
		require.NotNil(t, res)

		// Mimic the status manager persisting the outcome before the next edit.
		convApplyStatus(lw, res)
		require.NoError(t, r.k8Client.Update(ctx, lw))
	}

	templates := argo.templateNames(ns)
	assert.LessOrEqual(t, len(templates), maxWorkflowTemplateCount,
		"template versions must not exceed the cap after 20 edits, got %d: %v", len(templates), templates)

	if endSchedule {
		cron := argo.cronSpec(ns, name)
		require.NotNil(t, cron, "final spec is schedule: exactly one canonical CronWorkflow must exist")
		assert.Equal(t, 1, len(argo.cronNames(ns)), "no duplicate CronWorkflows after rapid edits")
		assert.Equal(t, lw.Spec.WorkflowTrigger.Schedule.Cron, cron.Spec.Schedules[0])
		require.NotNil(t, cron.Spec.WorkflowSpec.WorkflowTemplateRef)
		assert.Equal(t, lw.Status.WorkflowTemplate, cron.Spec.WorkflowSpec.WorkflowTemplateRef.Name,
			"CronWorkflow must reference the newest template")
		assert.Equal(t, name, lw.Status.CronWorkflow)
	} else {
		assert.Empty(t, argo.cronNames(ns), "final spec is dependency: no CronWorkflow may remain")
		assert.Equal(t, "", lw.Status.CronWorkflow)
		assert.NotEmpty(t, lw.Status.WorkflowTemplate)
	}
}

// ---------------------------------------------------------------------------
// A5: GC evicts oldest unprotected versions but never a template referenced
// by an in-flight workflow or a rerun template.
// ---------------------------------------------------------------------------

func TestConvA5_GCProtectsReferencedAndRerunTemplates(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a5", "default"

	lw := convLakeFlow(name, ns)
	argo := newConvergenceArgoFake()

	// Six regular versions, timestamps 1000..1005 (oldest -> newest).
	for _, ts := range []int64{1000, 1001, 1002, 1003, 1004, 1005} {
		tn := fmt.Sprintf("%s-template-%d", name, 1700000000+ts)
		argo.seedTemplate(convSeedTemplate(name, tn, ns, fmt.Sprintf("%d", 1700000000+ts), nil))
	}
	// The OLDEST version is referenced by an in-flight (running) workflow.
	oldest := fmt.Sprintf("%s-template-%d", name, 1700001000)
	argo.seedWorkflow(&argowfv1.Workflow{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name + "-running-1",
			Namespace: ns,
			Labels:    convLabels(name),
		},
		Spec: argowfv1.WorkflowSpec{
			WorkflowTemplateRef: &argowfv1.WorkflowTemplateRef{Name: oldest},
		},
		Status: argowfv1.WorkflowStatus{Phase: argowfv1.WorkflowRunning},
	})
	// A rerun-labeled template must be left to the rerun GC entirely.
	rerunTmpl := name + "-template-1700001005-retry-token"
	argo.seedTemplate(convSeedTemplate(name, rerunTmpl, ns, "1700001005", map[string]string{
		v1alpha1.IsRetryWorkflowLabel: "true",
	}))

	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(ctx, lw)

	remaining := argo.templateNames(ns)
	// Protected oldest survives.
	assert.Contains(t, remaining, oldest, "template referenced by an in-flight workflow must not be evicted")
	// Rerun template survives (managed by rerun GC).
	assert.Contains(t, remaining, rerunTmpl, "rerun-labeled template must not be evicted by version GC")
	// Newest cap versions survive.
	for _, ts := range []int64{1700001003, 1700001004, 1700001005} {
		assert.Contains(t, remaining, fmt.Sprintf("%s-template-%d", name, ts), "newest versions must be kept")
	}
	// The two oldest UNPROTECTED regular versions beyond the cap are evicted.
	deleted := argo.deleteCallNames("WorkflowTemplate")
	assert.Contains(t, deleted, fmt.Sprintf("%s-template-%d", name, 1700001001))
	assert.Contains(t, deleted, fmt.Sprintf("%s-template-%d", name, 1700001002))
	assert.NotContains(t, deleted, oldest, "protected referenced template must never be deleted")
	assert.NotContains(t, deleted, rerunTmpl, "rerun template must never be deleted by this GC")
}

func TestConvA5_GCStandardCapEvictsOldest(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a5b", "default"
	lw := convLakeFlow(name, ns)
	argo := newConvergenceArgoFake()
	for _, ts := range []int64{1000, 1001, 1002, 1003, 1004} {
		tn := fmt.Sprintf("%s-template-%d", name, 1700000000+ts)
		argo.seedTemplate(convSeedTemplate(name, tn, ns, fmt.Sprintf("%d", 1700000000+ts), nil))
	}
	p := newResourceProcessor(argo, newResourceValidator(argo), newResourceComparator())
	p.workflowTemplateGC(ctx, lw)

	remaining := argo.templateNames(ns)
	assert.Len(t, remaining, maxWorkflowTemplateCount)
	assert.Contains(t, remaining, fmt.Sprintf("%s-template-%d", name, 1700001002))
	assert.Contains(t, remaining, fmt.Sprintf("%s-template-%d", name, 1700001004))
	deleted := argo.deleteCallNames("WorkflowTemplate")
	assert.ElementsMatch(t, []string{
		fmt.Sprintf("%s-template-%d", name, 1700001000),
		fmt.Sprintf("%s-template-%d", name, 1700001001),
	}, deleted)
}

// ---------------------------------------------------------------------------
// A7: concurrent Process calls over mixed specs with cleanup failures
// overlaid must never leave more than one CronWorkflow for the LakeFlow.
// ---------------------------------------------------------------------------

func TestConvA7_ConcurrentEditsWithCleanupFailureSingleCron(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a7", "default"

	// anchor is a far-future version that the cap GC always keeps in the
	// newest-three set. The frozen k8 status (this concurrency harness does
	// not persist status between goroutine passes, unlike the real controller
	// loop) tracks the anchor so every concurrent Process takes the
	// update/migration path instead of the first-time create fallback.
	const anchorTS = "1900000000"
	anchor := name + "-template-" + anchorTS
	seedLW := convLakeFlow(name, ns)
	seedLW.Generation = 1
	seedLW.Spec.WorkflowTrigger.Schedule.Cron = "0 * * * *"
	seedLW.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate:   anchor,
		CronWorkflow:       name,
		ObservedGeneration: 1,
	}

	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, anchor, ns, anchorTS, nil))
	argo.seedCron(convSeedCron(name, ns, anchor))

	// The first four CronWorkflow deletions fail (cleanup failure overlay);
	// later attempts succeed.
	var failLeft int32 = 4
	argo.deleteHook = func(kind, _, _ string) error {
		if kind != "CronWorkflow" {
			return nil
		}
		if atomic.AddInt32(&failLeft, -1) >= 0 {
			return fmt.Errorf("simulated concurrent cleanup failure")
		}
		return nil
	}

	r := newConvergenceReconciler(t, argo, seedLW, convSteppingClock(1700000200))

	const goroutines = 20
	errCh := make(chan error, goroutines)
	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			lw := convLakeFlow(name, ns)
			lw.Generation = int64(100 + g)
			if g%2 == 0 {
				lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: fmt.Sprintf("up-%d", g), Namespace: ns}}
			} else {
				lw.Spec.WorkflowTrigger.Schedule.Cron = fmt.Sprintf("0 %d * * *", g%59)
			}
			_, err := r.Process(ctx, lw)
			errCh <- err
		}(g)
	}
	wg.Wait()
	close(errCh)

	sawCleanupFailure := false
	for err := range errCh {
		if err != nil && strings.Contains(err.Error(), "CronWorkflow deletion(s) failed") {
			sawCleanupFailure = true
		}
	}
	assert.True(t, sawCleanupFailure, "the overlay must produce at least one diagnosable cleanup failure")

	// Clear the failure injection and run one final convergence pass with the
	// last desired spec (schedule).
	atomic.StoreInt32(&failLeft, -100000)
	finalLW := convLakeFlow(name, ns)
	finalLW.Generation = 999
	finalLW.Spec.WorkflowTrigger.Schedule.Cron = "0 7 * * *"
	res, err := r.Process(ctx, finalLW)
	require.NoError(t, err, "final convergence pass must succeed once cleanup recovers")
	require.NotNil(t, res.Migration)
	assert.False(t, res.Migration.PendingCleanup())

	crons := argo.cronNames(ns)
	assert.Len(t, crons, 1, "exactly one CronWorkflow may exist for the LakeFlow, got %v", crons)
	assert.Equal(t, name, crons[0])
	assert.LessOrEqual(t, argo.peakCronCount(), 1, "no point during the burst may have had two CronWorkflows")

	cron := argo.cronSpec(ns, name)
	require.NotNil(t, cron)
	assert.Equal(t, []string{"0 7 * * *"}, cron.Spec.Schedules)
	if tn, ok := res.ResourceNames["WorkflowTemplate"]; ok && tn != "" {
		require.NotNil(t, cron.Spec.WorkflowSpec.WorkflowTemplateRef)
		assert.Equal(t, tn, cron.Spec.WorkflowSpec.WorkflowTemplateRef.Name)
	}
	assert.LessOrEqual(t, len(argo.templateNames(ns)), maxWorkflowTemplateCount)
}

// ---------------------------------------------------------------------------
// A8: a task-param edit that keeps the trigger class (schedule -> schedule)
// must not delete the canonical CronWorkflow or templates.
// ---------------------------------------------------------------------------

func TestConvA8_ScheduleToScheduleDoesNotDeleteTriggerResources(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-a8", "default"

	lw := convLakeFlow(name, ns)
	lw.Generation = 2
	lw.Spec.WorkflowTrigger.Schedule.Cron = "0 * * * *"
	lw.Status = v1alpha1.LakeFlowStatus{
		WorkflowTemplate:   name + "-template-1700000000",
		CronWorkflow:       name,
		ObservedGeneration: 1,
	}
	// Task parameter change only.
	lw.Spec.Tasks[0].TaskSpec.CommandExecutorSpec.InlineMode.Command = []string{"/bin/bash", "-c", "echo changed"}

	argo := newConvergenceArgoFake()
	argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", ns, "1700000000", nil))
	argo.seedCron(convSeedCron(name, ns, name+"-template-1700000000"))

	// Fixed clock matching the seeded template name so the update path is used.
	r := newConvergenceReconciler(t, argo, lw, func() time.Time { return time.Unix(1700000000, 0) })

	res, err := r.Process(ctx, lw)
	require.NoError(t, err)
	require.NotNil(t, res.Migration)
	assert.False(t, res.Migration.PendingCleanup())
	assert.Empty(t, res.Migration.DeletedCronWorkflows, "staying in schedule mode must not delete the CronWorkflow")

	assert.NotNil(t, argo.cronSpec(ns, name), "existing CronWorkflow must remain")
	assert.Empty(t, argo.deleteCallNames("CronWorkflow"), "no CronWorkflow deletion on a non-migration edit")
	assert.Empty(t, argo.deleteCallNames("WorkflowTemplate"), "within-cap templates must not be deleted")
}

// TestConvPruneRemovesStrayDuplicateCronWhenStayingSchedule verifies the
// list-based convergence removes labeled duplicate CronWorkflows while keeping
// the canonical <lakeflow-name> one — the A7 invariant in its simplest form.
func TestConvPruneRemovesStrayDuplicateCronWhenStayingSchedule(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-dup", "default"
	argo := newConvergenceArgoFake()
	argo.seedCron(convSeedCron(name, ns, name+"-template-1"))
	// A stray duplicate with a different object name but the same owning
	// LakeFlow labels (as a concurrent/interrupted migration could leave).
	stray := convSeedCron(name+"-stray", ns, name+"-template-old")
	stray.Labels = convLabels(name)
	argo.seedCron(stray)

	r := &reconcilerImpl{resourceManager: argo}
	desired := convLakeFlow(name, ns)
	desired.Spec.WorkflowTrigger.Schedule.Cron = "0 * * * *"
	existing := &v1alpha1.LakeFlow{}
	existing.Status.CronWorkflow = name

	report, err := r.pruneObsoleteCronWorkflows(ctx, desired, existing)
	require.NoError(t, err)
	require.NotNil(t, report)
	assert.False(t, report.PendingCleanup())
	assert.Contains(t, report.DeletedCronWorkflows, name+"-stray")
	assert.NotContains(t, report.DeletedCronWorkflows, name)
	assert.NotNil(t, argo.cronSpec(ns, name), "canonical CronWorkflow must be kept")
	assert.Nil(t, argo.cronSpec(ns, name+"-stray"), "stray duplicate must be pruned")
}

// TestConvPruneDeletesAllCronWhenLeavingSchedule verifies that switching to a
// non-schedule class removes every managed CronWorkflow, including names only
// known from the status hint.
func TestConvPruneDeletesAllCronWhenLeavingSchedule(t *testing.T) {
	ctx := context.Background()
	const name, ns = "conv-leave", "default"
	argo := newConvergenceArgoFake()
	argo.seedCron(convSeedCron(name, ns, name+"-template-1"))
	legacy := convSeedCron(name+"-legacy", ns, name+"-template-0")
	legacy.Labels = convLabels(name)
	argo.seedCron(legacy)

	r := &reconcilerImpl{resourceManager: argo}
	desired := convLakeFlow(name, ns) // no schedule, no dependency → immediate
	existing := &v1alpha1.LakeFlow{}
	existing.Status.CronWorkflow = name

	report, err := r.pruneObsoleteCronWorkflows(ctx, desired, existing)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{name, name + "-legacy"}, report.DeletedCronWorkflows)
	assert.Empty(t, argo.cronNames(ns))
}

// ---------------------------------------------------------------------------
// A6: migration convergence P95 budget (<= 2s) over repeated migrations.
// ---------------------------------------------------------------------------

func TestConvA6_MigrationP95UnderTwoSeconds(t *testing.T) {
	if testing.Short() {
		t.Skip("budget test skipped in -short mode")
	}
	const iterations = 61
	durations := make([]time.Duration, 0, iterations)
	for i := 0; i < iterations; i++ {
		ctx := context.Background()
		name := fmt.Sprintf("conv-p95-%d", i)
		lw := convLakeFlow(name, "default")
		lw.Generation = 2
		lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "up", Namespace: "default"}}
		lw.Status = v1alpha1.LakeFlowStatus{
			WorkflowTemplate:   name + "-template-1700000000",
			CronWorkflow:       name,
			ObservedGeneration: 1,
		}
		argo := newConvergenceArgoFake()
		argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", "default", "1700000000", nil))
		argo.seedCron(convSeedCron(name, "default", name+"-template-1700000000"))
		r := newConvergenceReconciler(t, argo, lw, func() time.Time { return time.Unix(1700000100, 0) })

		start := time.Now()
		_, err := r.Process(ctx, lw)
		durations = append(durations, time.Since(start))
		require.NoError(t, err)
	}
	sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
	p95 := durations[int(float64(len(durations))*0.95)]
	t.Logf("migration Process latency: p50=%v p95=%v max=%v", durations[len(durations)/2], p95, durations[len(durations)-1])
	assert.Less(t, p95, 2*time.Second, "P95 migration convergence must stay within the 2s acceptance budget")
}

// BenchmarkMigrationConvergence benchmarks one full schedule->dependency
// migration through the real converter and reconciler entry point.
func BenchmarkMigrationConvergence(b *testing.B) {
	for i := 0; i < b.N; i++ {
		b.StopTimer()
		ctx := context.Background()
		name := "conv-bench"
		lw := convLakeFlow(name, "default")
		lw.Generation = 2
		lw.Spec.WorkflowTrigger.Depend.Workflows = []v1alpha1.Upstream{{Name: "up", Namespace: "default"}}
		lw.Status = v1alpha1.LakeFlowStatus{
			WorkflowTemplate:   name + "-template-1700000000",
			CronWorkflow:       name,
			ObservedGeneration: 1,
		}
		argo := newConvergenceArgoFake()
		argo.seedTemplate(convSeedTemplate(name, name+"-template-1700000000", "default", "1700000000", nil))
		argo.seedCron(convSeedCron(name, "default", name+"-template-1700000000"))
		r := newConvergenceReconciler(b, argo, lw, func() time.Time { return time.Unix(1700000100, 0) })
		b.StartTimer()
		_, err := r.Process(ctx, lw)
		b.StopTimer()
		if err != nil {
			b.Fatalf("migration failed: %v", err)
		}
	}
}

// Compile-time assertion that the fake satisfies the production client
// interface exactly.
var _ argoclient.ArgoResourceClient = (*convergenceArgoFake)(nil)
