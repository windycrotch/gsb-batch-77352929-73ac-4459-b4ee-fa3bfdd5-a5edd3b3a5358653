// SPDX-License-Identifier: AGPL-3.0-only

package resourcemanager

import (
	"context"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	iamv1alpha1 "go.miloapis.com/milo/pkg/apis/iam/v1alpha1"
)

type PersonalOrganizationControllerConfig struct {
	// The name of the role to use when assigning owner permissions to the user
	// this organization is being created for. This role should be used to grant
	// the default set of permissions that should be granted to the user the
	// personal organization is being created.
	RoleName string `json:"roleName"`

	// The namespace the owner role exists in that will be assigned to the user
	// the organization is being created for.
	RoleNamespace string `json:"roleNamespace"`
}

// PersonalOrganizationController reconciles a User object and drives the
// reentrant personal-organization provisioning state machine implemented in
// provisioning.go.
//
// The controller is safe to run with duplicate triggers (and, in production,
// with leader election across replicas): every resource is addressed by a
// deterministic name derived from the user UID, every step is idempotent,
// same-user reconciliations are serialized in-process, and failed steps are
// retried with exponential backoff so a half-provisioned user converges to
// exactly one organization, one membership and — only after platform approval —
// one personal project.
type PersonalOrganizationController struct {
	Client client.Client

	Config PersonalOrganizationControllerConfig

	// The scheme is used to set the controller reference on the personal
	// organization.
	Scheme *runtime.Scheme

	// RestConfig is used to create an impersonated client for project creation.
	// When empty (e.g. fake-client unit tests) the controller's own client is
	// used for project creation.
	RestConfig *rest.Config

	// ProjectCreator optionally overrides the default project creation
	// transport (impersonated user client in production, controller client
	// when RestConfig is unset). It is primarily intended for tests and
	// alternative transports.
	ProjectCreator ProjectCreator

	// Now is the clock used for condition transition timestamps. It defaults to
	// time.Now and may be overridden in tests.
	Now func() time.Time

	// PendingRequeueInterval is the polling interval for users that are not yet
	// platform-approved. Defaults to 5s.
	PendingRequeueInterval time.Duration

	// BackoffBaseInterval is the first retry delay after a provisioning
	// failure. Defaults to 250ms.
	BackoffBaseInterval time.Duration

	// BackoffMaxInterval caps the exponential retry delay. Defaults to 30s.
	BackoffMaxInterval time.Duration

	// MaxConcurrentReconciles bounds parallel User reconciliations. The
	// per-user striped lock already makes same-user triggers safe; the bound
	// keeps the controller's API pressure and memory footprint predictable
	// during large registration bursts. Defaults to 16.
	MaxConcurrentReconciles int

	engineOnce sync.Once
	engine     *personalOrgEngine
}

// +kubebuilder:rbac:groups=iam.datumapis.com,resources=users,verbs=get;list;watch;update;patch
// +kubebuilder:rbac:groups=iam.datumapis.com,resources=users/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=organizations,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=organizationmemberships,verbs=get;list;watch;create;update;patch
// +kubebuilder:rbac:groups=resourcemanager.datumapis.com,resources=projects,verbs=create;get;list;watch;update;patch

// Reconcile is part of the main kubernetes reconciliation loop which aims to
// move the current state of the cluster closer to the desired state.
//
// For more details, check Reconcile and its Result here:
// - https://pkg.go.dev/sigs.k8s.io/controller-runtime@v0.25.3/pkg/reconcile
func (r *PersonalOrganizationController) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := logf.FromContext(ctx)

	// Get the user.
	user := &iamv1alpha1.User{}
	if err := r.Client.Get(ctx, req.NamespacedName, user); err != nil {
		if apierrors.IsNotFound(err) {
			logger.Info("User not found, skipping reconciliation", "user", req.NamespacedName)
			// Drop any per-user backoff state so the bookkeeping table cannot
			// grow with churned/deleted users.
			r.provisioningEngine().backoff.reset(req.NamespacedName.String())
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, fmt.Errorf("failed to get user: %w", err)
	}

	if !user.DeletionTimestamp.IsZero() {
		logger.Info("User is being deleted, skipping reconciliation", "user", user.Name)
		r.provisioningEngine().backoff.reset(req.NamespacedName.String())
		return ctrl.Result{}, nil
	}

	return r.provisioningEngine().reconcileUser(ctx, user)
}

// provisioningEngine lazily builds the shared state machine so that the striped
// locks and per-user backoff table survive across Reconcile calls on the same
// controller instance.
func (r *PersonalOrganizationController) provisioningEngine() *personalOrgEngine {
	r.engineOnce.Do(func() {
		r.engine = newPersonalOrgEngine(r)
	})
	return r.engine
}

// SetupWithManager sets up the controller with the Manager.
func (r *PersonalOrganizationController) SetupWithManager(mgr ctrl.Manager) error {
	maxConcurrent := r.MaxConcurrentReconciles
	if maxConcurrent <= 0 {
		maxConcurrent = 16
	}
	return ctrl.NewControllerManagedBy(mgr).
		For(&iamv1alpha1.User{}).
		Named("personal-organization").
		WithOptions(controller.Options{MaxConcurrentReconciles: maxConcurrent}).
		Complete(r)
}

// hashPersonalOrgName derives the stable 8-byte hex identifier used in the
// deterministic personal organization, membership and project names. It is
// stable for a given identity and distributes different identities across the
// name space.
func hashPersonalOrgName(name string) string {
	hasher := fnv.New32a()
	//revive:disable-next-line:unhandled-error a
	_, _ = hasher.Write([]byte(name))

	return hex.EncodeToString(hasher.Sum(nil))
}
