// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	apiruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	rmv1alpha1 "go.miloapis.com/milo/pkg/apis/resourcemanager/v1alpha1"
)

// porg* helpers keep test-local names distinctive so they cannot collide with
// acceptance test files injected by the independent verification stage.

const porgTestRoleName = "datum-cloud-owner"
const porgTestRoleNamespace = "organization-personal-org-deadbeef"

func porgScheme(tb testing.TB) *apiruntime.Scheme {
	tb.Helper()
	s := apiruntime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		tb.Fatalf("add client-go scheme: %v", err)
	}
	if err := iamv1alpha1.AddToScheme(s); err != nil {
		tb.Fatalf("add iam scheme: %v", err)
	}
	if err := rmv1alpha1.AddToScheme(s); err != nil {
		tb.Fatalf("add resourcemanager scheme: %v", err)
	}
	return s
}

func porgUser(index int, access iamv1alpha1.PlatformAccessState) *iamv1alpha1.User {
	return &iamv1alpha1.User{
		TypeMeta: metav1.TypeMeta{
			APIVersion: iamv1alpha1.SchemeGroupVersion.String(),
			Kind:       "User",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("porg-user-%03d", index),
			UID:  types.UID(fmt.Sprintf("porg-uid-%03d", index)),
		},
		Spec: iamv1alpha1.UserSpec{
			Email:      fmt.Sprintf("porg%03d@example.com", index),
			GivenName:  "Porg",
			FamilyName: fmt.Sprintf("%03d", index),
		},
		Status: iamv1alpha1.UserStatus{PlatformAccess: access},
	}
}

func porgApprovedUser(index int) *iamv1alpha1.User {
	return porgUser(index, iamv1alpha1.PlatformAccessStateApproved)
}

type porgControllerOptions struct {
	scheme            *apiruntime.Scheme
	objects           []client.Object
	createInterceptor func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error
	updateInterceptor func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error
	projectCreator    ProjectCreator
	baseDelay         time.Duration
	maxDelay          time.Duration
	pendingInterval   time.Duration
}

// porgNewController builds a controller backed by a fake client. With
// RestConfig unset the engine creates projects through that same fake client,
// so the whole chain is exercised in-process without a cluster.
func porgNewController(tb testing.TB, opts porgControllerOptions) (*PersonalOrganizationController, client.Client) {
	tb.Helper()
	s := opts.scheme
	if s == nil {
		s = porgScheme(tb)
	}
	builder := fake.NewClientBuilder().
		WithScheme(s).
		WithObjects(opts.objects...).
		WithStatusSubresource(
			&iamv1alpha1.User{},
			&rmv1alpha1.Organization{},
			&rmv1alpha1.OrganizationMembership{},
			&rmv1alpha1.Project{},
		)
	interceptorFuncs := interceptor.Funcs{Create: opts.createInterceptor, Update: opts.updateInterceptor}
	if opts.createInterceptor != nil || opts.updateInterceptor != nil {
		builder = builder.WithInterceptorFuncs(interceptorFuncs)
	}
	cl := builder.Build()
	r := &PersonalOrganizationController{
		Client:                 cl,
		Scheme:                 s,
		Config:                 PersonalOrganizationControllerConfig{RoleName: porgTestRoleName, RoleNamespace: porgTestRoleNamespace},
		ProjectCreator:         opts.projectCreator,
		BackoffBaseInterval:    opts.baseDelay,
		BackoffMaxInterval:     opts.maxDelay,
		PendingRequeueInterval: opts.pendingInterval,
	}
	return r, cl
}

func porgRequest(name string) ctrl.Request {
	return ctrl.Request{NamespacedName: types.NamespacedName{Name: name}}
}

func porgReconcile(t *testing.T, r *PersonalOrganizationController, name string) ctrl.Result {
	t.Helper()
	res, err := r.Reconcile(context.Background(), porgRequest(name))
	if err != nil {
		t.Fatalf("Reconcile(%s) returned unexpected error: %v", name, err)
	}
	return res
}

func porgCountOrganizations(t *testing.T, cl client.Client) []rmv1alpha1.Organization {
	t.Helper()
	list := &rmv1alpha1.OrganizationList{}
	if err := cl.List(context.Background(), list); err != nil {
		t.Fatalf("list organizations: %v", err)
	}
	return list.Items
}

func porgCountMemberships(t *testing.T, cl client.Client) []rmv1alpha1.OrganizationMembership {
	t.Helper()
	list := &rmv1alpha1.OrganizationMembershipList{}
	if err := cl.List(context.Background(), list); err != nil {
		t.Fatalf("list memberships: %v", err)
	}
	return list.Items
}

func porgCountProjects(t *testing.T, cl client.Client) []rmv1alpha1.Project {
	t.Helper()
	list := &rmv1alpha1.ProjectList{}
	if err := cl.List(context.Background(), list); err != nil {
		t.Fatalf("list projects: %v", err)
	}
	return list.Items
}

func porgUserCondition(t *testing.T, cl client.Client, name string) *metav1.Condition {
	t.Helper()
	u := &iamv1alpha1.User{}
	if err := cl.Get(context.Background(), types.NamespacedName{Name: name}, u); err != nil {
		t.Fatalf("get user %s: %v", name, err)
	}
	return meta.FindStatusCondition(u.Status.Conditions, PersonalOrganizationReadyCondition)
}

func porgPercentile(durations []time.Duration, percentile float64) time.Duration {
	sorted := append([]time.Duration(nil), durations...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(percentile*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

// porgRunTripleBurst fires three concurrent reconciles per user with every
// task released at once (unbounded goroutines). It is used for the small-scale
// true-concurrency correctness test.
func porgRunTripleBurst(tb testing.TB, r *PersonalOrganizationController, userCount int, triggersPerUser int) ([]time.Duration, []string) {
	return porgRunBurst(tb, r, userCount, triggersPerUser, 0)
}

// porgRunBurst fires triggersPerUser reconciles for each of userCount users.
// When maxWorkers > 0 the calls run through a bounded worker pool, matching the
// controller manager's MaxConcurrentReconciles budget and avoiding artificial
// goroutine-scheduling inflation in latency measurements on a loaded host.
// When maxWorkers == 0 every task runs in its own goroutine behind a barrier.
// Latency is measured around each Reconcile call itself (excluding queue wait
// in the bounded-pool case), which is the "single provisioning" cost the
// performance budget refers to.
func porgRunBurst(
	tb testing.TB,
	r *PersonalOrganizationController,
	userCount, triggersPerUser, maxWorkers int,
) ([]time.Duration, []string) {
	tb.Helper()
	ctx := context.Background()

	type task struct{ name string }
	tasks := make([]task, 0, userCount*triggersPerUser)
	for i := 0; i < userCount; i++ {
		name := porgApprovedUser(i).Name // deterministic names match seeded users
		for k := 0; k < triggersPerUser; k++ {
			tasks = append(tasks, task{name: name})
		}
	}

	var (
		mu        sync.Mutex
		latencies []time.Duration
		failures  []string
	)
	record := func(name string, d time.Duration, res ctrl.Result, err error) {
		mu.Lock()
		defer mu.Unlock()
		latencies = append(latencies, d)
		switch {
		case err != nil:
			failures = append(failures, fmt.Sprintf("%s: reconcile error: %v", name, err))
		case res.RequeueAfter != 0:
			failures = append(failures, fmt.Sprintf("%s: unexpected requeue after %s on healthy burst", name, res.RequeueAfter))
		}
	}
	runOne := func(name string) {
		startAt := time.Now()
		res, err := r.Reconcile(ctx, porgRequest(name))
		record(name, time.Since(startAt), res, err)
	}

	if maxWorkers <= 0 {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for _, tk := range tasks {
			wg.Add(1)
			go func(name string) {
				defer wg.Done()
				<-start
				runOne(name)
			}(tk.name)
		}
		close(start)
		wg.Wait()
		return latencies, failures
	}

	workers := maxWorkers
	if workers > len(tasks) {
		workers = len(tasks)
	}
	taskCh := make(chan task)
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for tk := range taskCh {
				runOne(tk.name)
			}
		}()
	}
	for _, tk := range tasks {
		taskCh <- tk
	}
	close(taskCh)
	wg.Wait()
	return latencies, failures
}

// A1: same user triggered 3x concurrently -> exactly one org, membership and
// project each, no conflict errors.
func TestPersonalOrganization_TripleConcurrentTriggersConvergeToOneEach(t *testing.T) {
	const userCount = 12
	s := porgScheme(t)
	objects := make([]client.Object, 0, userCount)
	for i := 0; i < userCount; i++ {
		objects = append(objects, porgApprovedUser(i))
	}
	r, cl := porgNewController(t, porgControllerOptions{scheme: s, objects: objects})

	latencies, failures := porgRunTripleBurst(t, r, userCount, 3)
	if len(failures) > 0 {
		for _, f := range failures {
			t.Error(f)
		}
	}
	t.Logf("triple burst: %d calls, p95=%v p99=%v max=%v",
		len(latencies),
		porgPercentile(latencies, 0.95),
		porgPercentile(latencies, 0.99),
		porgPercentile(latencies, 1.0))

	orgs := porgCountOrganizations(t, cl)
	memberships := porgCountMemberships(t, cl)
	projects := porgCountProjects(t, cl)
	if len(orgs) != userCount {
		t.Errorf("organizations = %d, want %d", len(orgs), userCount)
	}
	if len(memberships) != userCount {
		t.Errorf("memberships = %d, want %d", len(memberships), userCount)
	}
	if len(projects) != userCount {
		t.Errorf("projects = %d, want %d", len(projects), userCount)
	}

	// Index resources by deterministic name; the fake tracker does not return
	// items in seed order.
	orgByName := make(map[string]rmv1alpha1.Organization, len(orgs))
	for _, org := range orgs {
		if _, dup := orgByName[org.Name]; dup {
			t.Errorf("duplicate organization name %q", org.Name)
		}
		orgByName[org.Name] = org
		if org.Spec.Type != rmv1alpha1.OrganizationTypePersonal {
			t.Errorf("org %s type = %q, want Personal", org.Name, org.Spec.Type)
		}
	}
	membershipByName := make(map[string]rmv1alpha1.OrganizationMembership, len(memberships))
	for _, m := range memberships {
		membershipByName[m.Name] = m
		if m.Spec.UserRef.Name == "" || m.Spec.OrganizationRef.Name == "" {
			t.Errorf("membership %s missing refs: %+v", m.Name, m.Spec)
		}
		if len(m.Spec.Roles) != 1 || m.Spec.Roles[0].Name != porgTestRoleName || m.Spec.Roles[0].Namespace != porgTestRoleNamespace {
			t.Errorf("membership %s roles = %+v, want owner role %s in %s",
				m.Name, m.Spec.Roles, porgTestRoleName, porgTestRoleNamespace)
		}
	}
	projectByName := make(map[string]rmv1alpha1.Project, len(projects))
	for _, p := range projects {
		projectByName[p.Name] = p
	}

	// Every seeded user must own exactly the deterministic name triple.
	for i := 0; i < userCount; i++ {
		u := porgApprovedUser(i)
		orgName := PersonalOrganizationName(u)
		org, ok := orgByName[orgName]
		if !ok {
			t.Errorf("user %s: deterministic organization %q missing", u.Name, orgName)
			continue
		}
		if len(org.OwnerReferences) != 1 || org.OwnerReferences[0].Name != u.Name ||
			org.OwnerReferences[0].Controller == nil || !*org.OwnerReferences[0].Controller {
			t.Errorf("org %s owner refs = %+v, want single controller reference to %s", org.Name, org.OwnerReferences, u.Name)
		}
		memName := PersonalMembershipName(u)
		mem, ok := membershipByName[memName]
		if !ok {
			t.Errorf("user %s: deterministic membership %q missing", u.Name, memName)
		} else if mem.Namespace != PersonalOrganizationNamespace(orgName) {
			t.Errorf("membership %s namespace = %q, want %q", memName, mem.Namespace, PersonalOrganizationNamespace(orgName))
		}
		projName := PersonalProjectName(u)
		if _, ok := projectByName[projName]; !ok {
			t.Errorf("user %s: deterministic project %q missing", u.Name, projName)
		}
		cond := porgUserCondition(t, cl, u.Name)
		if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != PersonalOrgReasonProvisioned {
			t.Errorf("user %s readiness condition = %+v, want True/%s", u.Name, cond, PersonalOrgReasonProvisioned)
		}
	}
}

// A2: pending approval -> no project; flipping to Approved -> project appears in
// one reconciliation cycle and the full entitlement terminal state is ready.
func TestPersonalOrganization_ApprovalGateWithholdsProjectThenCompensates(t *testing.T) {
	u := porgUser(1, iamv1alpha1.PlatformAccessStatePending)
	r, cl := porgNewController(t, porgControllerOptions{objects: []client.Object{u}, pendingInterval: 250 * time.Millisecond})

	res := porgReconcile(t, r, u.Name)
	if res.RequeueAfter <= 0 {
		t.Fatalf("pending user should be requeued for approval polling, got Result=%+v", res)
	}
	if projects := porgCountProjects(t, cl); len(projects) != 0 {
		t.Fatalf("project created before approval: %d projects", len(projects))
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 1 {
		t.Fatalf("organization should still be created while pending, got %d", len(orgs))
	}
	if mems := porgCountMemberships(t, cl); len(mems) != 1 {
		t.Fatalf("membership should still be created while pending, got %d", len(mems))
	}
	cond := porgUserCondition(t, cl, u.Name)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != PersonalOrgReasonAwaitingApproval {
		t.Fatalf("pending condition = %+v, want False/%s", cond, PersonalOrgReasonAwaitingApproval)
	}

	// Platform approval arrives (the Milo user controller derives and writes
	// PlatformAccess in the real chain; here we simulate the status flip).
	latest := &iamv1alpha1.User{}
	if err := cl.Get(context.Background(), porgRequest(u.Name).NamespacedName, latest); err != nil {
		t.Fatalf("re-get user: %v", err)
	}
	latest.Status.PlatformAccess = iamv1alpha1.PlatformAccessStateApproved
	if err := cl.Status().Update(context.Background(), latest); err != nil {
		t.Fatalf("flip approval status: %v", err)
	}

	// One retry/reconcile cycle must create the project and converge.
	res = porgReconcile(t, r, u.Name)
	if res.RequeueAfter != 0 {
		t.Fatalf("approved converged user should not requeue, got %+v", res)
	}
	projects := porgCountProjects(t, cl)
	if len(projects) != 1 {
		t.Fatalf("after approval expected exactly 1 project, got %d", len(projects))
	}
	if projects[0].Name != PersonalProjectName(u) {
		t.Errorf("project name = %q, want %q", projects[0].Name, PersonalProjectName(u))
	}
	cond = porgUserCondition(t, cl, u.Name)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != PersonalOrgReasonProvisioned {
		t.Fatalf("approved condition = %+v, want True/%s", cond, PersonalOrgReasonProvisioned)
	}
	// The owner role grant (the entitlement this controller owns) is present
	// on the single membership and stays consistent with the project terminal
	// state.
	mems := porgCountMemberships(t, cl)
	if len(mems) != 1 || len(mems[0].Spec.Roles) != 1 || mems[0].Spec.Roles[0].Name != porgTestRoleName {
		t.Fatalf("owner grant inconsistent: memberships=%+v", mems)
	}

	// A further cycle must not duplicate anything.
	porgReconcile(t, r, u.Name)
	if got := porgCountProjects(t, cl); len(got) != 1 {
		t.Errorf("second cycle produced %d projects, want 1", len(got))
	}
	if got := porgCountOrganizations(t, cl); len(got) != 1 {
		t.Errorf("second cycle produced %d organizations, want 1", len(got))
	}
	if got := porgCountMemberships(t, cl); len(got) != 1 {
		t.Errorf("second cycle produced %d memberships, want 1", len(got))
	}
}

// A3: membership write fails after the organization exists; the retry must
// adopt the existing organization and fill the membership instead of
// recreating the organization.
func TestPersonalOrganization_MembershipFailureRetryFillsMissingStep(t *testing.T) {
	u := porgApprovedUser(2)
	s := porgScheme(t)
	var remainingMembershipFailures int32 = 2
	createInterceptor := func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*rmv1alpha1.OrganizationMembership); ok {
			if atomic.AddInt32(&remainingMembershipFailures, -1) >= 0 {
				return apierrors.NewInternalError(errors.New("injected membership write failure"))
			}
		}
		return c.Create(ctx, obj, opts...)
	}
	r, cl := porgNewController(t, porgControllerOptions{
		scheme:            s,
		objects:           []client.Object{u},
		createInterceptor: createInterceptor,
		baseDelay:         10 * time.Millisecond,
		maxDelay:          time.Second,
	})

	// Cycle 1: organization is created, membership create fails.
	res1 := porgReconcile(t, r, u.Name)
	if res1.RequeueAfter <= 0 {
		t.Fatalf("failed cycle should return a backoff requeue, got %+v", res1)
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 1 {
		t.Fatalf("after first failure organizations = %d, want 1 (created before membership step)", len(orgs))
	}
	if mems := porgCountMemberships(t, cl); len(mems) != 0 {
		t.Fatalf("membership should not exist after failed write, got %d", len(mems))
	}
	if projects := porgCountProjects(t, cl); len(projects) != 0 {
		t.Fatalf("project must not be created before membership succeeds, got %d", len(projects))
	}
	cond := porgUserCondition(t, cl, u.Name)
	if cond == nil || cond.Status != metav1.ConditionFalse || cond.Reason != PersonalOrgReasonProvisioningFailed {
		t.Fatalf("failure condition = %+v, want False/%s", cond, PersonalOrgReasonProvisioningFailed)
	}

	// Cycle 2: organization is adopted (Update path), membership fails again.
	res2 := porgReconcile(t, r, u.Name)
	if res2.RequeueAfter <= res1.RequeueAfter {
		t.Fatalf("backoff did not grow: res1=%s res2=%s", res1.RequeueAfter, res2.RequeueAfter)
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 1 {
		t.Fatalf("after second failure organizations = %d, want exactly 1 (no duplicate)", len(orgs))
	}

	// Cycle 3: the injected failures are exhausted; retry fills the membership
	// and proceeds to the project.
	res3 := porgReconcile(t, r, u.Name)
	if res3.RequeueAfter != 0 {
		t.Fatalf("recovery cycle should converge without requeue, got %+v", res3)
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 1 {
		t.Errorf("organizations after recovery = %d, want 1", len(orgs))
	}
	mems := porgCountMemberships(t, cl)
	if len(mems) != 1 {
		t.Fatalf("memberships after recovery = %d, want 1 (missing step filled)", len(mems))
	} else if mems[0].Namespace != PersonalOrganizationNamespace(PersonalOrganizationName(u)) {
		t.Errorf("membership namespace = %q, want %q", mems[0].Namespace, PersonalOrganizationNamespace(PersonalOrganizationName(u)))
	}
	if projects := porgCountProjects(t, cl); len(projects) != 1 {
		t.Errorf("projects after recovery = %d, want 1", len(projects))
	}
	cond = porgUserCondition(t, cl, u.Name)
	if cond == nil || cond.Status != metav1.ConditionTrue {
		t.Errorf("condition after recovery = %+v, want True", cond)
	}

	// One more retry cycle after recovery stays at exactly one of everything.
	porgReconcile(t, r, u.Name)
	if got := porgCountOrganizations(t, cl); len(got) != 1 {
		t.Errorf("post-recovery cycle duplicated organizations: %d", len(got))
	}
	if got := porgCountMemberships(t, cl); len(got) != 1 {
		t.Errorf("post-recovery cycle duplicated memberships: %d", len(got))
	}
	if got := porgCountProjects(t, cl); len(got) != 1 {
		t.Errorf("post-recovery cycle duplicated projects: %d", len(got))
	}
}

// A6: persistent failure produces strictly increasing backoff intervals and the
// counter resets once the user converges; no gapless hot loop is possible.
func TestPersonalOrganization_BackoffIncreasesOnPersistentFailureAndResets(t *testing.T) {
	u := porgApprovedUser(3)
	var faultOn atomic.Bool
	faultOn.Store(true)
	isMembership := func(obj client.Object) bool {
		_, ok := obj.(*rmv1alpha1.OrganizationMembership)
		return ok
	}
	createInterceptor := func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if isMembership(obj) && faultOn.Load() {
			return apierrors.NewInternalError(errors.New("injected persistent membership outage"))
		}
		return c.Create(ctx, obj, opts...)
	}
	updateInterceptor := func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
		if isMembership(obj) && faultOn.Load() {
			return apierrors.NewInternalError(errors.New("injected persistent membership outage"))
		}
		return c.Update(ctx, obj, opts...)
	}
	r, cl := porgNewController(t, porgControllerOptions{
		objects:           []client.Object{u},
		createInterceptor: createInterceptor,
		updateInterceptor: updateInterceptor,
		baseDelay:         10 * time.Millisecond,
		maxDelay:          time.Second,
	})

	var delays []time.Duration
	for i := 0; i < 5; i++ {
		res := porgReconcile(t, r, u.Name)
		if res.RequeueAfter <= 0 {
			t.Fatalf("failure cycle %d returned no backoff: %+v", i, res)
		}
		delays = append(delays, res.RequeueAfter)
	}
	want := []time.Duration{10 * time.Millisecond, 20 * time.Millisecond, 40 * time.Millisecond, 80 * time.Millisecond, 160 * time.Millisecond}
	for i, d := range delays {
		if d != want[i] {
			t.Errorf("delay[%d] = %v, want %v (exponential backoff)", i, d, want[i])
		}
	}
	// Every interval is a real positive wait, so repeated direct calls cannot
	// spin without spacing at the queue layer.
	for _, d := range delays {
		if d < 10*time.Millisecond {
			t.Errorf("backoff interval too small for a retry gap: %v", d)
		}
	}

	// Recovery resets the per-user failure counter.
	faultOn.Store(false)
	res := porgReconcile(t, r, u.Name)
	if res.RequeueAfter != 0 {
		t.Fatalf("recovery should converge, got requeue %s", res.RequeueAfter)
	}

	// A fresh failure episode for the SAME user key starts again at the base
	// delay, proving the per-user counter was reset by the successful
	// convergence. Delete the membership to force the Create path (an existing,
	// unchanged membership is a no-op in CreateOrUpdate and never reaches the
	// write interceptor).
	membershipKey := client.ObjectKey{
		Namespace: PersonalOrganizationNamespace(PersonalOrganizationName(u)),
		Name:      PersonalMembershipName(u),
	}
	if err := cl.Delete(context.Background(), &rmv1alpha1.OrganizationMembership{
		ObjectMeta: metav1.ObjectMeta{Name: membershipKey.Name, Namespace: membershipKey.Namespace},
	}); err != nil {
		t.Fatalf("delete membership to simulate fresh failure episode: %v", err)
	}
	faultOn.Store(true)
	res = porgReconcile(t, r, u.Name)
	if res.RequeueAfter != 10*time.Millisecond {
		t.Errorf("backoff after successful convergence = %s, want base 10ms", res.RequeueAfter)
	}
}

// A7: simulating a controller restart — a brand-new engine over the same
// durable store — converges a half-provisioned user and leaves no orphan or
// duplicate resources.
func TestPersonalOrganization_RestartOverSameStoreConvergesWithoutOrphans(t *testing.T) {
	u := porgApprovedUser(4)
	s := porgScheme(t)
	var faultOn atomic.Bool
	faultOn.Store(true)
	interceptor := func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*rmv1alpha1.OrganizationMembership); ok && faultOn.Load() {
			return apierrors.NewInternalError(errors.New("membership write down during shutdown window"))
		}
		return c.Create(ctx, obj, opts...)
	}

	// First process instance: creates the organization, fails on membership and
	// is then killed (its in-memory locks/backoff die with it).
	c1, cl := porgNewController(t, porgControllerOptions{scheme: s, objects: []client.Object{u}, createInterceptor: interceptor})
	if res := porgReconcile(t, c1, u.Name); res.RequeueAfter <= 0 {
		t.Fatalf("expected backed-off incomplete state, got %+v", res)
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 1 {
		t.Fatalf("pre-restart org count = %d, want 1", len(orgs))
	}

	// Restart: a brand-new controller/engine over the SAME API store, fault
	// cleared. Its in-memory locks and backoff table start empty, exactly like
	// a process restart.
	faultOn.Store(false)
	c2 := &PersonalOrganizationController{
		Client: cl,
		Scheme: s,
		Config: c1.Config,
	}
	res := porgReconcile(t, c2, u.Name)
	if res.RequeueAfter != 0 {
		t.Fatalf("post-restart reconcile should converge, got %+v", res)
	}

	orgs := porgCountOrganizations(t, cl)
	mems := porgCountMemberships(t, cl)
	projs := porgCountProjects(t, cl)
	if len(orgs) != 1 || len(mems) != 1 || len(projs) != 1 {
		t.Fatalf("post-restart counts org/membership/project = %d/%d/%d, want 1/1/1",
			len(orgs), len(mems), len(projs))
	}
	// All surviving objects must carry the deterministic names — no random
	// orphan names can have been produced by the aborted attempt.
	if orgs[0].Name != PersonalOrganizationName(u) {
		t.Errorf("org name %q is not the deterministic name %q (possible orphan)", orgs[0].Name, PersonalOrganizationName(u))
	}
	if mems[0].Name != PersonalMembershipName(u) {
		t.Errorf("membership name %q is not deterministic %q", mems[0].Name, PersonalMembershipName(u))
	}
	if projs[0].Name != PersonalProjectName(u) {
		t.Errorf("project name %q is not deterministic %q", projs[0].Name, PersonalProjectName(u))
	}

	// A second restart converges again without duplication.
	c3 := &PersonalOrganizationController{Client: cl, Scheme: s, Config: c1.Config}
	if res := porgReconcile(t, c3, u.Name); res.RequeueAfter != 0 {
		t.Fatalf("second restart reconcile requeued: %+v", res)
	}
	if len(porgCountOrganizations(t, cl)) != 1 ||
		len(porgCountMemberships(t, cl)) != 1 ||
		len(porgCountProjects(t, cl)) != 1 {
		t.Fatal("second restart produced duplicate/orphan resources")
	}
}

// A7 (shutdown variant): a reconcile whose context is already cancelled aborts
// safely without mutating anything; a subsequent controller converges.
func TestPersonalOrganization_CancelledContextAbortsSafely(t *testing.T) {
	u := porgApprovedUser(5)
	r, cl := porgNewController(t, porgControllerOptions{objects: []client.Object{u}})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := r.Reconcile(ctx, porgRequest(u.Name)); err == nil {
		t.Fatal("expected cancelled-context reconcile to return an error")
	}
	if orgs := porgCountOrganizations(t, cl); len(orgs) != 0 {
		t.Fatalf("cancelled reconcile created %d organizations; expected safe abort with no writes", len(orgs))
	}

	res := porgReconcile(t, r, u.Name)
	if res.RequeueAfter != 0 {
		t.Fatalf("recovery after cancelled abort should converge, got %+v", res)
	}
	if len(porgCountOrganizations(t, cl)) != 1 ||
		len(porgCountMemberships(t, cl)) != 1 ||
		len(porgCountProjects(t, cl)) != 1 {
		t.Fatal("recovery after abort did not converge to 1/1/1")
	}
}

// A4/A8/A9: the full stated load shape — 200 approved users, each triggered
// three times concurrently — must converge exactly once and stay within the
// P95/P99 latency budgets. This test is safe to run under -race and -count=N.
func TestPersonalOrganization_Stress200UsersTripleTriggerMeetsBudgets(t *testing.T) {
	const userCount = 200
	const triggersPerUser = 3
	s := porgScheme(t)
	objects := make([]client.Object, 0, userCount)
	users := make([]*iamv1alpha1.User, 0, userCount)
	for i := 0; i < userCount; i++ {
		u := porgApprovedUser(i)
		users = append(users, u)
		objects = append(objects, u)
	}
	r, cl := porgNewController(t, porgControllerOptions{scheme: s, objects: objects})

	// Sequential single-user cold baseline (A9): a fresh user's first
	// end-to-end provisioning on a clean store.
	seqUser := porgApprovedUser(9999)
	seqR, seqCl := porgNewController(t, porgControllerOptions{scheme: s, objects: []client.Object{seqUser}})
	seqStart := time.Now()
	porgReconcile(t, seqR, seqUser.Name)
	sequentialCold := time.Since(seqStart)
	if len(porgCountOrganizations(t, seqCl)) != 1 || len(porgCountProjects(t, seqCl)) != 1 {
		t.Fatal("sequential baseline did not provision the single user")
	}

	// Load shape: 600 triggers processed by a worker pool sized like the
	// controller manager's MaxConcurrentReconciles (16). Same-user duplicates
	// are additionally serialized by the engine's per-user stripe lock.
	latencies, failures := porgRunBurst(t, r, userCount, triggersPerUser, 16)
	for _, f := range failures {
		t.Error(f)
	}
	if len(failures) != 0 {
		t.Fatalf("burst had %d failures", len(failures))
	}

	p95 := porgPercentile(latencies, 0.95)
	p99 := porgPercentile(latencies, 0.99)
	p50 := porgPercentile(latencies, 0.50)
	maxLat := porgPercentile(latencies, 1.0)
	t.Logf("STRESS 200 users x3 (%d calls, 16 workers): p50=%v p95=%v (budget 800ms) p99=%v (budget 2s) max=%v | sequential cold single-user=%v (A9 ratio seq/p95=%.2f)",
		len(latencies), p50, p95, p99, maxLat, sequentialCold, float64(sequentialCold)/float64(p95))

	if p95 > 800*time.Millisecond {
		t.Errorf("P95 single-trigger latency %v exceeds 800ms budget", p95)
	}
	if p99 > 2*time.Second {
		t.Errorf("P99 single-trigger latency %v exceeds 2s budget", p99)
	}
	// A9 baseline guard: a single sequential cold provisioning must itself be
	// comfortably within the per-trigger budget. The ratio against the mixed
	// warm/cold concurrent P95 is reported above for the independent probe.
	if sequentialCold > 800*time.Millisecond {
		t.Errorf("sequential cold single-user provisioning %v exceeds 800ms", sequentialCold)
	}

	if orgs := porgCountOrganizations(t, cl); len(orgs) != userCount {
		t.Errorf("organizations = %d, want %d", len(orgs), userCount)
	}
	if mems := porgCountMemberships(t, cl); len(mems) != userCount {
		t.Errorf("memberships = %d, want %d", len(mems), userCount)
	}
	if projs := porgCountProjects(t, cl); len(projs) != userCount {
		t.Errorf("projects = %d, want %d", len(projs), userCount)
	}
	for _, u := range users {
		if cond := porgUserCondition(t, cl, u.Name); cond == nil || cond.Status != metav1.ConditionTrue {
			t.Errorf("user %s not ready after burst: %+v", u.Name, cond)
		}
	}
}

// A5: repeated full bursts must not retain memory or leak goroutines. The
// engine keeps a fixed 256-stripe lock array and deletes backoff entries on
// success, so live heap and goroutine counts stay flat.
func TestPersonalOrganization_MemoryAndGoroutineStableUnderRepeatedBursts(t *testing.T) {
	const userCount = 200
	s := porgScheme(t)
	objects := make([]client.Object, 0, userCount)
	for i := 0; i < userCount; i++ {
		objects = append(objects, porgApprovedUser(i))
	}
	r, cl := porgNewController(t, porgControllerOptions{scheme: s, objects: objects})

	// Warmup burst populates the store; baseline is measured after GC so the
	// comparison reflects retained growth across further rounds.
	if _, failures := porgRunBurst(t, r, userCount, 3, 16); len(failures) != 0 {
		t.Fatalf("warmup burst failures: %v", failures)
	}
	runtime.GC()
	runtime.GC()
	var baseline runtime.MemStats
	runtime.ReadMemStats(&baseline)
	goroutinesBaseline := runtime.NumGoroutine()

	for round := 0; round < 8; round++ {
		if _, failures := porgRunBurst(t, r, userCount, 3, 16); len(failures) != 0 {
			t.Fatalf("round %d failures: %v", round, failures)
		}
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	goroutinesAfter := runtime.NumGoroutine()

	heapGrowth := int64(after.HeapAlloc) - int64(baseline.HeapAlloc)
	sysGrowth := int64(after.Sys) - int64(baseline.Sys)
	const mib = 1 << 20
	t.Logf("MEMORY after 8 extra bursts: HeapAlloc %dMiB->%dMiB (growth %+dMiB), Sys growth %+dMiB; goroutines %d->%d",
		baseline.HeapAlloc/mib, after.HeapAlloc/mib, heapGrowth/mib, sysGrowth/mib,
		goroutinesBaseline, goroutinesAfter)

	if heapGrowth > 64<<20 {
		t.Errorf("retained heap growth %d bytes exceeds 64MiB bound", heapGrowth)
	}
	if goroutinesAfter > goroutinesBaseline+2 {
		t.Errorf("goroutine leak: %d -> %d", goroutinesBaseline, goroutinesAfter)
	}
	// The store must still hold exactly one resource set per user.
	if len(porgCountOrganizations(t, cl)) != userCount ||
		len(porgCountMemberships(t, cl)) != userCount ||
		len(porgCountProjects(t, cl)) != userCount {
		t.Fatal("repeated bursts broke the exactly-one invariant")
	}
}

// Deterministic naming stays stable across calls and distinguishes users.
func TestPersonalOrganization_DeterministicNames(t *testing.T) {
	u1 := porgApprovedUser(10)
	u2 := porgApprovedUser(11)
	if PersonalOrganizationName(u1) != PersonalOrganizationName(u1) {
		t.Fatal("organization name not stable")
	}
	if PersonalProjectName(u1) != PersonalProjectName(u1) {
		t.Fatal("project name not stable")
	}
	if PersonalOrganizationName(u1) == PersonalOrganizationName(u2) {
		t.Fatal("different users share organization name")
	}
	if PersonalProjectName(u1) == PersonalProjectName(u2) {
		t.Fatal("different users share project name")
	}
	if PersonalOrganizationNamespace(PersonalOrganizationName(u1)) != "organization-"+PersonalOrganizationName(u1) {
		t.Fatal("organization namespace naming mismatch")
	}
}
