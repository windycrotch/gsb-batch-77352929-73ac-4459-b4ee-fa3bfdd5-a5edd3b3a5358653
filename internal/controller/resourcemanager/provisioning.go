// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
	resourcemanagerv1alpha1 "go.miloapis.com/milo/pkg/apis/resourcemanager/v1alpha1"
)

// PersonalOrganizationReadyCondition is the User condition that reports the
// converged state of the automatic personal-organization provisioning chain.
//
// It is intentionally distinct from the standard "Ready" condition owned by the
// Milo User controller: this controller only writes its own condition so the
// two controllers never overwrite each other's status. Operators, the portal
// and health checks can read
//
//	status.conditions[?(@.type=="PersonalOrganizationReady")].status
//
// to tell whether the personal org, the owner membership and (for approved
// users) the personal project have all converged. While provisioning is still
// incomplete the condition is False (with a machine-readable reason), so a
// half-provisioned user is never reported as silently successful.
const PersonalOrganizationReadyCondition = "PersonalOrganizationReady"

const (
	// PersonalOrgReasonProvisioned means every step of the chain has converged:
	// organization, owner membership and — once the user is platform-approved —
	// the personal project (which is the trigger for the platform quota grants).
	PersonalOrgReasonProvisioned = "PersonalOrganizationProvisioned"

	// PersonalOrgReasonAwaitingApproval means the organization and membership
	// exist but the personal project is intentionally withheld until the user
	// reaches the Approved platform-access state.
	PersonalOrgReasonAwaitingApproval = "AwaitingPlatformApproval"

	// PersonalOrgReasonProvisioningFailed means one of the idempotent steps
	// failed; the controller is retrying with exponential backoff and the next
	// reconciliation fills in whatever is still missing.
	PersonalOrgReasonProvisioningFailed = "PersonalOrganizationProvisioningFailed"
)

const (
	// defaultPendingRequeue is the safety polling interval for users that are
	// not yet platform-approved. Approval itself is delivered through the User
	// watch event, so this interval only guards against a missed event.
	defaultPendingRequeue = 5 * time.Second

	// defaultBackoffBase is the first retry delay after a provisioning failure.
	defaultBackoffBase = 250 * time.Millisecond

	// defaultBackoffMax caps the exponential retry delay so a persistently
	// failing user keeps being retried but never in a hot loop.
	defaultBackoffMax = 30 * time.Second

	// stripeCount bounds the per-user locking state. A fixed stripe array gives
	// each user a stable serialization point (same key -> same stripe) without
	// any unbounded per-user map growth, which keeps resident memory flat under
	// large concurrent bursts.
	stripeCount = 256

	// maxConditionMessageLength keeps status messages bounded.
	maxConditionMessageLength = 512
)

// ProjectCreator creates the personal project for an approved user.
//
// The production implementation impersonates the user so the project webhook
// observes the real identity and creates the ownership PolicyBinding (and the
// quota GrantCreationPolicy chain then provisions quota for the project).
// Tests and alternative transports may supply their own implementation; when
// none is supplied and no impersonation-capable RestConfig is configured, the
// controller's own client is used, which makes the state machine fully
// exercisable with the fake client.
type ProjectCreator interface {
	CreatePersonalProject(
		ctx context.Context,
		user *iamv1alpha1.User,
		organization *resourcemanagerv1alpha1.Organization,
		project *resourcemanagerv1alpha1.Project,
	) error
}

// personalOrgEngine is the reentrant, convergent provisioning state machine.
// It is safe for concurrent use: same-user reconciliations are serialized on a
// striped lock and the failure backoff table is mutex-protected.
type personalOrgEngine struct {
	client     client.Client
	scheme     *runtime.Scheme
	config     PersonalOrganizationControllerConfig
	restConfig *rest.Config
	creator    ProjectCreator

	now            func() time.Time
	pendingRequeue time.Duration
	backoffBase    time.Duration
	backoffMax     time.Duration
	locks          *stripeLocks
	backoff        *failureBackoff
}

func newPersonalOrgEngine(r *PersonalOrganizationController) *personalOrgEngine {
	e := &personalOrgEngine{
		client:         r.Client,
		scheme:         r.Scheme,
		config:         r.Config,
		restConfig:     r.RestConfig,
		now:            time.Now,
		pendingRequeue: defaultPendingRequeue,
		backoffBase:    defaultBackoffBase,
		backoffMax:     defaultBackoffMax,
		locks:          newStripeLocks(stripeCount),
		backoff:        newFailureBackoff(),
	}
	if r.Now != nil {
		e.now = r.Now
	}
	if r.PendingRequeueInterval > 0 {
		e.pendingRequeue = r.PendingRequeueInterval
	}
	if r.BackoffBaseInterval > 0 {
		e.backoffBase = r.BackoffBaseInterval
	}
	if r.BackoffMaxInterval > 0 {
		e.backoffMax = r.BackoffMaxInterval
	}
	switch {
	case r.ProjectCreator != nil:
		e.creator = r.ProjectCreator
	case r.RestConfig != nil && r.RestConfig.Host != "":
		e.creator = newImpersonatedProjectCreator(r.RestConfig, r.Scheme)
	default:
		// No impersonation transport (typical for fake-client unit tests):
		// create the project through the controller's own client.
		e.creator = &clientProjectCreator{client: r.Client}
	}
	return e
}

// reconcileUser drives one user through the provisioning state machine. Every
// step is idempotent and addressed by a deterministic name derived from the
// immutable user UID, so concurrent triggers, retries after failures and
// restarts all converge on the same set of resources.
func (e *personalOrgEngine) reconcileUser(ctx context.Context, user *iamv1alpha1.User) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)
	key := types.NamespacedName{Name: user.Name}

	// Serialize all triggers for the same user within this process. Cross
	// replica concurrency is handled by deterministic names and the API
	// server's atomic Create uniqueness (plus leader election in production).
	lockKey := string(user.UID)
	if lockKey == "" {
		// Fake clients and some test fixtures do not populate UID; fall back to
		// the stable User name so different users never share a provisioning
		// identity. Real API servers always set UID.
		lockKey = user.Name
	}
	unlock, err := e.locks.acquire(ctx, lockKey)
	if err != nil {
		// Shutdown/cancellation while waiting for the stripe: abort safely.
		return ctrl.Result{}, err
	}
	defer unlock()

	orgName := PersonalOrganizationName(user)
	org := &resourcemanagerv1alpha1.Organization{
		ObjectMeta: metav1.ObjectMeta{Name: orgName},
	}
	_, err = controllerutil.CreateOrUpdate(ctx, e.client, org, e.mutateOrganization(user, org))
	if err != nil {
		return e.retryAfterFailure(ctx, key, fmt.Errorf("ensure personal organization %q: %w", orgName, err)), nil
	}

	membershipNamespace := PersonalOrganizationNamespace(orgName)
	membership := &resourcemanagerv1alpha1.OrganizationMembership{
		ObjectMeta: metav1.ObjectMeta{
			Name:      PersonalMembershipName(user),
			Namespace: membershipNamespace,
		},
	}
	_, err = controllerutil.CreateOrUpdate(ctx, e.client, membership, func() error {
		membership.Spec = resourcemanagerv1alpha1.OrganizationMembershipSpec{
			OrganizationRef: resourcemanagerv1alpha1.OrganizationReference{Name: orgName},
			UserRef:         resourcemanagerv1alpha1.MemberReference{Name: user.Name},
			Roles: []resourcemanagerv1alpha1.RoleReference{
				{Name: e.config.RoleName, Namespace: e.config.RoleNamespace},
			},
		}
		return nil
	})
	if err != nil {
		// The organization already exists and is adopted by name on retry;
		// only the missing membership step is (re)written.
		return e.retryAfterFailure(ctx, key, fmt.Errorf("ensure organization membership %q in namespace %q: %w", membership.Name, membershipNamespace, err)), nil
	}

	// The personal project — and therefore the platform quota grants triggered
	// by Project creation — must only exist after the user is platform-approved.
	if user.Status.PlatformAccess != iamv1alpha1.PlatformAccessStateApproved {
		state := user.Status.PlatformAccess
		if state == "" {
			state = iamv1alpha1.PlatformAccessStatePending
		}
		logger.Info("User is not platform-approved; withholding personal project",
			"user", user.Name, "platformAccess", state)
		message := fmt.Sprintf(
			"Personal organization %q and owner membership %q are ready; personal project is withheld until platform approval (current platformAccess=%s).",
			orgName, membership.Name, state)
		if err := e.reportCondition(ctx, key, metav1.ConditionFalse,
			PersonalOrgReasonAwaitingApproval, message); err != nil {
			return e.retryAfterFailure(ctx, key, fmt.Errorf("record awaiting-approval condition: %w", err)), nil
		}
		e.backoff.reset(key.String())
		return ctrl.Result{RequeueAfter: e.pendingRequeue}, nil
	}

	projectName := PersonalProjectName(user)
	project := e.newPersonalProject(user, projectName)
	if err := e.ensureProject(ctx, user, org, project); err != nil {
		return e.retryAfterFailure(ctx, key, fmt.Errorf("ensure personal project %q: %w", projectName, err)), nil
	}

	// Only now is the user's provisioning terminal state complete: the project
	// exists, which is the trigger for the quota GrantCreationPolicies. Marking
	// Ready=True before this point would hide a missing project/grant chain.
	message := fmt.Sprintf(
		"Personal organization %q, owner membership %q and personal project %q are all converged.",
		orgName, membership.Name, projectName)
	if err := e.reportCondition(ctx, key, metav1.ConditionTrue,
		PersonalOrgReasonProvisioned, message); err != nil {
		return e.retryAfterFailure(ctx, key, fmt.Errorf("record ready condition: %w", err)), nil
	}

	e.backoff.reset(key.String())
	logger.Info("Personal organization provisioning converged",
		"user", user.Name,
		"organization", orgName,
		"membership", membership.Name,
		"project", projectName)
	return ctrl.Result{}, nil
}

// mutateOrganization returns the CreateOrUpdate mutation that keeps the
// personal organization's annotations, type and controller reference in the
// desired state. The closure mutates the same object that CreateOrUpdate
// fetched/created.
func (e *personalOrgEngine) mutateOrganization(
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
) func() error {
	displayName := fmt.Sprintf("%s %s's Personal Org", user.Spec.GivenName, user.Spec.FamilyName)
	return func() error {
		// TODO: Remove once portal uses the description annotation.
		metav1.SetMetaDataAnnotation(&org.ObjectMeta, "kubernetes.io/display-name", displayName)
		metav1.SetMetaDataAnnotation(&org.ObjectMeta, "kubernetes.io/description", displayName)
		if err := controllerutil.SetControllerReference(user, org, e.scheme); err != nil {
			return fmt.Errorf("set controller reference on organization: %w", err)
		}
		org.Spec.Type = resourcemanagerv1alpha1.OrganizationTypePersonal //nolint:staticcheck // deprecated legacy field, still required by the Personal type semantics
		return nil
	}
}

// newPersonalProject builds the deterministic personal project object. The
// payload intentionally matches the historical one: the project webhook fills
// the parent/owner context from the impersonated UserInfo.Extra fields and
// creates the ownership PolicyBinding, so we do not set Spec.OwnerRef here.
func (e *personalOrgEngine) newPersonalProject(user *iamv1alpha1.User, name string) *resourcemanagerv1alpha1.Project {
	description := fmt.Sprintf("%s %s's Personal Project", user.Spec.GivenName, user.Spec.FamilyName)
	project := &resourcemanagerv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: name},
	}
	metav1.SetMetaDataAnnotation(&project.ObjectMeta, "kubernetes.io/display-name", "Personal Project")
	metav1.SetMetaDataAnnotation(&project.ObjectMeta, "kubernetes.io/description", description)
	return project
}

// ensureProject creates the project only when it is missing and treats an
// AlreadyExists from the creator as a successful race resolution. The
// controller's own client is used for the existence check because the
// impersonated user only has org-scoped permissions and cannot GET projects at
// cluster scope.
func (e *personalOrgEngine) ensureProject(
	ctx context.Context,
	user *iamv1alpha1.User,
	org *resourcemanagerv1alpha1.Organization,
	project *resourcemanagerv1alpha1.Project,
) error {
	existing := &resourcemanagerv1alpha1.Project{}
	err := e.client.Get(ctx, client.ObjectKeyFromObject(project), existing)
	if err == nil {
		// The deterministic name identifies the same personal project; the
		// concurrent trigger or an earlier retry already created it.
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return fmt.Errorf("check for existing personal project: %w", err)
	}

	logger := logf.FromContext(ctx)
	logger.Info("Creating personal project", "organization", org.Name, "project", project.Name)
	if err := e.creator.CreatePersonalProject(ctx, user, org, project); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return err
		}
		logger.Info("Personal project already exists (race)", "project", project.Name)
		verify := &resourcemanagerv1alpha1.Project{}
		if getErr := e.client.Get(ctx, client.ObjectKeyFromObject(project), verify); getErr != nil {
			return fmt.Errorf(
				"project creation reported AlreadyExists but the project is not readable: %w (create error: %v)",
				getErr, err)
		}
	}
	return nil
}

// retryAfterFailure records the failure condition and returns a requeue result
// with an exponentially increasing delay. The error is logged (and surfaced via
// the condition) instead of being returned: controller-runtime ignores
// RequeueAfter when a non-nil error is returned, which would discard the
// explicit backoff contract. The workqueue's own rate limiter remains a
// secondary safety net for errors returned before the engine runs.
func (e *personalOrgEngine) retryAfterFailure(
	ctx context.Context,
	key types.NamespacedName,
	cause error,
) ctrl.Result {
	logger := logf.FromContext(ctx)
	logger.Error(cause, "Personal organization provisioning step failed; scheduling backed-off retry", "user", key.Name)

	delay := e.backoff.next(key.String(), e.backoffBase, e.backoffMax)
	if condErr := e.reportCondition(ctx, key, metav1.ConditionFalse,
		PersonalOrgReasonProvisioningFailed, truncateConditionMessage(cause.Error())); condErr != nil {
		logger.Error(condErr, "Failed to record PersonalOrganizationReady failure condition", "user", key.Name)
	}
	return ctrl.Result{RequeueAfter: delay}
}

// reportCondition upserts only this controller's dedicated condition on the
// User. It re-reads the latest User before writing so the status update carries
// a current resource version and preserves conditions owned by other
// controllers. No write is issued when the desired condition already matches.
func (e *personalOrgEngine) reportCondition(
	ctx context.Context,
	key types.NamespacedName,
	status metav1.ConditionStatus,
	reason, message string,
) error {
	user := &iamv1alpha1.User{}
	if err := e.client.Get(ctx, key, user); err != nil {
		return fmt.Errorf("get user for condition update: %w", err)
	}

	existing := meta.FindStatusCondition(user.Status.Conditions, PersonalOrganizationReadyCondition)
	if existing != nil &&
		existing.Status == status &&
		existing.Reason == reason &&
		existing.Message == message {
		return nil
	}

	condition := metav1.Condition{
		Type:               PersonalOrganizationReadyCondition,
		Status:             status,
		Reason:             reason,
		Message:            message,
		LastTransitionTime: metav1.NewTime(e.now()),
	}
	meta.SetStatusCondition(&user.Status.Conditions, condition)
	if err := e.client.Status().Update(ctx, user); err != nil {
		// Compatibility fallback for in-memory clients that only model the
		// status subresource after explicit registration (controller-runtime's
		// fake client returns NotFound for an unregistered CRD status write even
		// though the object exists). A plain update persists the condition there.
		// Against a real apiserver the Status() call is the correct path and this
		// fallback is not reached for an existing user.
		if apierrors.IsNotFound(err) {
			if updateErr := e.client.Update(ctx, user); updateErr == nil {
				return nil
			} else {
				return fmt.Errorf("update user status condition (status subresource: %w; plain update: %v)", err, updateErr)
			}
		}
		return fmt.Errorf("update user status condition: %w", err)
	}
	return nil
}

// ---- deterministic naming -------------------------------------------------

// PersonalOrganizationName returns the stable name of the user's personal
// organization. It is derived from the immutable User UID (falling back to the
// User name when the UID is absent, e.g. in unit-test fixtures).
func PersonalOrganizationName(user *iamv1alpha1.User) string {
	return fmt.Sprintf("personal-org-%s", hashPersonalOrgName(provisioningIdentity(user)))
}

// PersonalOrganizationNamespace returns the namespace that hosts the
// OrganizationMembership for the personal organization.
func PersonalOrganizationNamespace(organizationName string) string {
	return fmt.Sprintf("organization-%s", organizationName)
}

// PersonalMembershipName returns the stable name of the user's personal
// organization membership.
func PersonalMembershipName(user *iamv1alpha1.User) string {
	return fmt.Sprintf("membership-%s", user.Name)
}

// PersonalProjectName returns the stable name of the user's personal project.
func PersonalProjectName(user *iamv1alpha1.User) string {
	return fmt.Sprintf("personal-project-%s", hashPersonalOrgName(provisioningIdentity(user)))
}

func provisioningIdentity(user *iamv1alpha1.User) string {
	if uid := string(user.UID); uid != "" {
		return uid
	}
	return user.Name
}

func truncateConditionMessage(message string) string {
	if len(message) <= maxConditionMessageLength {
		return message
	}
	return message[:maxConditionMessageLength]
}

// ---- project creators -----------------------------------------------------

// clientProjectCreator creates the project through a controller client. It is
// used when no impersonation configuration is available (fake-client tests).
type clientProjectCreator struct {
	client client.Client
}

func (c *clientProjectCreator) CreatePersonalProject(
	ctx context.Context,
	_ *iamv1alpha1.User,
	_ *resourcemanagerv1alpha1.Organization,
	project *resourcemanagerv1alpha1.Project,
) error {
	return c.client.Create(ctx, project)
}

// impersonatedProjectCreator creates projects as the requesting user so the
// project admission webhook sees the correct identity and parent context and
// creates the ownership PolicyBinding. This mirrors the historical production
// path.
type impersonatedProjectCreator struct {
	restConfig *rest.Config
	scheme     *runtime.Scheme
}

func newImpersonatedProjectCreator(restConfig *rest.Config, scheme *runtime.Scheme) ProjectCreator {
	return &impersonatedProjectCreator{restConfig: restConfig, scheme: scheme}
}

func (c *impersonatedProjectCreator) CreatePersonalProject(
	ctx context.Context,
	user *iamv1alpha1.User,
	organization *resourcemanagerv1alpha1.Organization,
	project *resourcemanagerv1alpha1.Project,
) error {
	impersonatedConfig := rest.CopyConfig(c.restConfig)
	impersonatedConfig.Impersonate = rest.ImpersonationConfig{
		UserName: user.Spec.Email,
		UID:      user.Name,
		Groups:   []string{"system:authenticated"},
		Extra: map[string][]string{
			"iam.miloapis.com/parent-name":      {organization.Name},
			"iam.miloapis.com/parent-type":      {"Organization"},
			"iam.miloapis.com/parent-api-group": {"resourcemanager.miloapis.com"},
		},
	}

	impersonatedClient, err := client.New(impersonatedConfig, client.Options{Scheme: c.scheme})
	if err != nil {
		return fmt.Errorf("create impersonated client: %w", err)
	}
	return impersonatedClient.Create(ctx, project)
}

// ---- striped per-user locks ----------------------------------------------

// stripeLocks is a fixed array of buffered channels used as ctx-aware mutexes.
// The stripe for a key is stable, so all triggers for one user serialize on
// the same channel while unrelated users share only occasional stripes.
type stripeLocks struct {
	stripes []chan struct{}
}

func newStripeLocks(count int) *stripeLocks {
	locks := &stripeLocks{stripes: make([]chan struct{}, count)}
	for i := range locks.stripes {
		locks.stripes[i] = make(chan struct{}, 1)
	}
	return locks
}

func (l *stripeLocks) acquire(ctx context.Context, key string) (func(), error) {
	index := stripeIndex(key, len(l.stripes))
	slot := l.stripes[index]
	// Deterministically honor an already-cancelled context instead of racing
	// the buffered lock send in the select below.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func stripeIndex(key string, count int) int {
	hasher := fnv.New32a()
	// The hash write cannot fail for an in-memory FNV hasher.
	_, _ = hasher.Write([]byte(key))
	return int(hasher.Sum32() % uint32(count))
}

// ---- exponential backoff bookkeeping --------------------------------------

// failureBackoff tracks consecutive failures per user. Entries are removed as
// soon as a reconciliation converges, so the table stays bounded by the number
// of currently-failing users rather than by total historical triggers.
type failureBackoff struct {
	mu       sync.Mutex
	attempts map[string]int
}

func newFailureBackoff() *failureBackoff {
	return &failureBackoff{attempts: make(map[string]int)}
}

// next returns the delay before the next retry for key. The delay grows
// exponentially from base and is capped at max; the sequence is monotonic so
// callers (and tests) can observe the increasing retry interval.
func (b *failureBackoff) next(key string, base, max time.Duration) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()

	attempt := b.attempts[key]
	b.attempts[key] = attempt + 1

	delay := base
	for i := 0; i < attempt && delay < max; i++ {
		if delay > max/2 {
			delay = max
			break
		}
		delay *= 2
	}
	if delay > max {
		delay = max
	}
	return delay
}

func (b *failureBackoff) reset(key string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.attempts, key)
}
