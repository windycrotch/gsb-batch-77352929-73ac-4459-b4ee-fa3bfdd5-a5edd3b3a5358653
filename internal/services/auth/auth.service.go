package authsvc

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/danielgtaylor/huma/v2"
	envsvc "github.com/froz42/kerbernetes/internal/services/env"
	k8ssvc "github.com/froz42/kerbernetes/internal/services/k8s"
	ldapgroupbindingssvc "github.com/froz42/kerbernetes/internal/services/k8s/ldapgroupbindings"
	k8smodels "github.com/froz42/kerbernetes/internal/services/k8s/models"
	serviceaccountssvc "github.com/froz42/kerbernetes/internal/services/k8s/serviceaccounts"
	ldapsvc "github.com/froz42/kerbernetes/internal/services/ldap"
	v1 "github.com/froz42/kerbernetes/k8s/api/rbac.kerbernetes.io/v1"
	"github.com/samber/do"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
)

// reconcileTimeout bounds a single authorization reconciliation. Mutation
// happens on a context detached from the request, so a client disconnect or a
// server shutdown cannot interrupt the create/update/delete sequence and leave
// a half-built binding set behind.
const reconcileTimeout = 15 * time.Second

type AuthService interface {
	AuthAccount(ctx context.Context, username string) (*k8smodels.Credentials, error)
	// BeginShutdown stops accepting new logins and waits for in-flight ones to
	// finish. It returns once they are done or the given context expires.
	BeginShutdown(ctx context.Context) error
}

type authService struct {
	env                  envsvc.Env
	namespace            string
	serviceAccountsSvc   serviceaccountssvc.ServiceAccountsService
	ldapGroupBindingsSvc ldapgroupbindingssvc.LdapGroupBindingService
	ldapSvc              ldapsvc.LDAPSvc
	logger               *slog.Logger

	// userLocks serializes logins per username so concurrent requests for the
	// same account cannot interleave their read-modify-write reconciliation.
	userLocks *keyedMutex

	// Shutdown coordination.
	drainMu  sync.Mutex
	draining bool
	inflight sync.WaitGroup
}

func NewProvider() func(i *do.Injector) (AuthService, error) {
	return func(i *do.Injector) (AuthService, error) {
		return New(
			do.MustInvoke[envsvc.EnvSvc](i),
			do.MustInvoke[serviceaccountssvc.ServiceAccountsService](i),
			do.MustInvoke[ldapgroupbindingssvc.LdapGroupBindingService](i),
			do.MustInvoke[ldapsvc.LDAPSvc](i),
			do.MustInvoke[k8ssvc.K8sService](i).GetNamespace(),
			do.MustInvoke[*slog.Logger](i),
		)
	}
}

func New(
	configService envsvc.EnvSvc,
	serviceAccountsSvc serviceaccountssvc.ServiceAccountsService,
	ldapGroupBindingsSvc ldapgroupbindingssvc.LdapGroupBindingService,
	ldapSvc ldapsvc.LDAPSvc,
	namespace string,
	logger *slog.Logger,
) (AuthService, error) {
	return NewWithDependencies(
		configService.GetEnv(),
		serviceAccountsSvc,
		ldapGroupBindingsSvc,
		ldapSvc,
		namespace,
		logger,
	), nil
}

// NewWithDependencies assembles the auth service from explicit collaborators.
// It lets tests drive the real login path against an in-process fake Kubernetes
// API and a simulated LDAP directory with no cluster credentials.
func NewWithDependencies(
	env envsvc.Env,
	serviceAccountsSvc serviceaccountssvc.ServiceAccountsService,
	ldapGroupBindingsSvc ldapgroupbindingssvc.LdapGroupBindingService,
	ldapSvc ldapsvc.LDAPSvc,
	namespace string,
	logger *slog.Logger,
) AuthService {
	return &authService{
		env:                  env,
		namespace:            namespace,
		serviceAccountsSvc:   serviceAccountsSvc,
		ldapGroupBindingsSvc: ldapGroupBindingsSvc,
		ldapSvc:              ldapSvc,
		logger:               logger.With("service", "auth"),
		userLocks:            newKeyedMutex(),
	}
}

func (s *authService) AuthAccount(
	ctx context.Context,
	username string,
) (*k8smodels.Credentials, error) {
	s.logger.Info("Authenticating user", "username", username)

	release, err := s.enterLogin()
	if err != nil {
		return nil, err
	}
	defer release()

	// Serialize concurrent logins for the same account. Requests for other
	// accounts proceed in parallel.
	unlock := s.userLocks.Lock(username)
	defer unlock()

	sa, err := s.serviceAccountsSvc.UpsertServiceAccount(ctx, username)
	if err != nil {
		s.logger.Error("Failed to upsert service account", "username", username, "error", err)
		return nil, retryableError("Failed to upsert service account")
	}

	// in case of LDAP we first try to get the user from LDAP
	if s.env.LDAPEnabled {
		if err := s.ldapReconcile(ctx, username, sa); err != nil {
			return nil, err
		}
	}

	token, err := s.serviceAccountsSvc.IssueToken(ctx, sa.Name)
	if err != nil {
		s.logger.Error("Failed to issue token", "username", username, "error", err)
		return nil, retryableError("Failed to issue token")
	}
	s.logger.Info("Token issued for user", "username", username)

	return &k8smodels.Credentials{
		Kind:       "ExecCredential",
		ApiVersion: "client.authentication.k8s.io/v1beta1",
		Status: &k8smodels.Status{
			Token:               token.Status.Token,
			ExpirationTimestamp: token.Status.ExpirationTimestamp.Time,
		},
	}, nil
}

// enterLogin registers an in-flight login unless the service is draining.
func (s *authService) enterLogin() (func(), error) {
	s.drainMu.Lock()
	defer s.drainMu.Unlock()

	if s.draining {
		return nil, huma.Error503ServiceUnavailable(
			"service is shutting down, please retry",
		)
	}
	s.inflight.Add(1)
	return s.inflight.Done, nil
}

// BeginShutdown flips the draining flag and waits for in-flight logins.
func (s *authService) BeginShutdown(ctx context.Context) error {
	s.drainMu.Lock()
	s.draining = true
	s.drainMu.Unlock()

	done := make(chan struct{})
	go func() {
		s.inflight.Wait()
		close(done)
	}()

	select {
	case <-done:
		s.logger.Info("All in-flight logins finished")
		return nil
	case <-ctx.Done():
		s.logger.Warn("Timed out waiting for in-flight logins", "error", ctx.Err())
		return ctx.Err()
	}
}

// retryableError marks a transient backend failure. Every concurrent login for
// the user surfaces the same retryable class instead of a mix of success and
// opaque 500s.
func retryableError(msg string) error {
	return huma.Error503ServiceUnavailable(msg + " (retryable)")
}

func (s *authService) ldapReconcile(
	ctx context.Context,
	username string,
	sa *corev1.ServiceAccount,
) error {
	user, err := s.ldapSvc.GetUser(ctx, username)
	if err != nil {
		s.logger.Error("Failed to get user from LDAP", "username", username, "error", err)
		return huma.Error401Unauthorized("failed to authenticate user on LDAP")
	}
	groups, err := s.ldapSvc.GetUserGroups(ctx, user.DN)
	if err != nil {
		s.logger.Error(
			"Failed to get user groups from LDAP",
			"username",
			username,
			"error",
			err,
		)
		return huma.Error401Unauthorized("failed to authenticate user on LDAP")
	}
	s.logger.Info(
		"User authenticated via LDAP",
		"username",
		username,
		"dn",
		user.DN,
		"groups",
		groups,
	)

	groupsMap := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		groupsMap[group] = struct{}{}
	}

	// The snapshot is a deep copy, so the desired set is computed against the
	// bindings as of this login and never mutated underneath us.
	userBindings := s.selectUserBindings(groupsMap)

	// Reconciliation mutates cluster state; do it on a detached, bounded
	// context so a request cancellation cannot stop it midway and leave a
	// partially applied set of bindings.
	reconcileCtx, cancel := context.WithTimeout(
		context.WithoutCancel(ctx),
		reconcileTimeout,
	)
	defer cancel()

	if err := s.reconcileBindings(reconcileCtx, sa.Name, userBindings); err != nil {
		s.logger.Error(
			"Failed to reconcile bindings",
			"username",
			username,
			"error",
			err,
		)
		return retryableError("Failed to reconcile bindings")
	}
	return nil
}

// selectUserBindings returns the group bindings whose LDAP group the user is a
// member of, as deep copies owned by this login.
func (s *authService) selectUserBindings(
	groups map[string]struct{},
) []*v1.LdapGroupBinding {
	ldapBindings := s.ldapGroupBindingsSvc.GetBindings()
	userBindings := make([]*v1.LdapGroupBinding, 0, len(ldapBindings))
	for _, binding := range ldapBindings {
		if _, exists := groups[binding.Spec.LdapGroupDN]; exists {
			userBindings = append(userBindings, binding.DeepCopy())
		}
	}
	return userBindings
}

// desiredBinding is the normalized form of a managed ClusterRoleBinding or
// RoleBinding that a login should end up with.
type desiredBinding struct {
	cluster   bool
	name      string
	namespace string
	group     string
	roleRef   rbacv1.RoleRef
	subject   rbacv1.Subject
}

func (d desiredBinding) key() string {
	if d.cluster {
		return "cluster:" + d.name
	}
	return "role:" + d.namespace + "/" + d.name
}

func (s *authService) reconcileBindings(
	ctx context.Context,
	saName string,
	ldapGroupBindings []*v1.LdapGroupBinding,
) error {
	s.logger.Info(
		"Starting reconciliation of ClusterRoleBindings and RoleBindings for ServiceAccount",
		"serviceAccount", saName,
	)

	subject := rbacv1.Subject{
		Kind:      "ServiceAccount",
		Name:      saName,
		Namespace: s.namespace,
	}

	// ------------------------------
	// 1. Build the desired state
	// ------------------------------
	desired := make(map[string]desiredBinding)
	for _, ldapGroupBinding := range ldapGroupBindings {
		for _, binding := range ldapGroupBinding.Spec.Bindings {
			name := serviceaccountssvc.GenBindingName(saName, binding.Name, ldapGroupBinding.Name)
			switch binding.Kind {
			case "ClusterRole":
				want := desiredBinding{
					cluster: true,
					name:    name,
					group:   ldapGroupBinding.Name,
					roleRef: rbacv1.RoleRef{
						APIGroup: "rbac.authorization.k8s.io",
						Kind:     "ClusterRole",
						Name:     binding.Name,
					},
					subject: subject,
				}
				desired[want.key()] = want
			case "Role":
				if binding.Namespace == "" {
					s.logger.Warn(
						"Skipping RoleBinding due to missing namespace",
						"serviceAccount", saName,
						"roleName", binding.Name,
					)
					continue
				}
				want := desiredBinding{
					name:      name,
					namespace: binding.Namespace,
					group:     ldapGroupBinding.Name,
					roleRef: rbacv1.RoleRef{
						APIGroup: binding.ApiGroup,
						Kind:     binding.Kind,
						Name:     binding.Name,
					},
					subject: subject,
				}
				desired[want.key()] = want
			default:
				s.logger.Warn(
					"Skipping unsupported binding kind",
					"serviceAccount", saName,
					"kind", binding.Kind,
					"name", binding.Name,
				)
			}
		}
	}

	// ------------------------------
	// 2. Apply the desired state
	// ------------------------------
	existingCluster, err := s.serviceAccountsSvc.GetClusterRoleBindings(ctx, saName)
	if err != nil {
		return err
	}
	clusterByName := make(map[string]rbacv1.ClusterRoleBinding, len(existingCluster))
	for _, b := range existingCluster {
		clusterByName[b.Name] = b
	}

	existingRole, err := s.serviceAccountsSvc.GetRoleBindings(ctx, saName)
	if err != nil {
		return err
	}
	roleByKey := make(map[string]rbacv1.RoleBinding, len(existingRole))
	for _, b := range existingRole {
		roleByKey["role:"+b.Namespace+"/"+b.Name] = b
	}

	for _, want := range desired {
		if err := s.applyBinding(ctx, saName, want, clusterByName, roleByKey); err != nil {
			return err
		}
	}

	// ------------------------------
	// 3. Remove bindings no longer needed
	// ------------------------------
	if err := s.removeStaleBindings(ctx, saName, desired); err != nil {
		return err
	}

	s.logger.Info(
		"Completed reconciliation of bindings",
		"serviceAccount", saName,
		"desiredBindings", len(desired),
	)
	return nil
}

func (s *authService) applyBinding(
	ctx context.Context,
	saName string,
	want desiredBinding,
	clusterByName map[string]rbacv1.ClusterRoleBinding,
	roleByKey map[string]rbacv1.RoleBinding,
) error {
	if want.cluster {
		if current, ok := clusterByName[want.name]; ok {
			if bindingMatchesCluster(current, want) {
				return nil
			}
			_, err := s.serviceAccountsSvc.UpdateClusterRoleBinding(
				ctx, saName, want.roleRef.Name, want.group,
			)
			return err
		}
		// Idempotent: an AlreadyExists from a concurrent writer converges too.
		_, err := s.serviceAccountsSvc.CreateClusterRoleBinding(
			ctx, saName, want.roleRef.Name, want.group,
		)
		return err
	}

	if current, ok := roleByKey[want.key()]; ok {
		if bindingMatchesRole(current, want) {
			return nil
		}
		_, err := s.serviceAccountsSvc.UpdateRoleBinding(
			ctx, saName, want.namespace, want.roleRef, want.group,
		)
		return err
	}
	_, err := s.serviceAccountsSvc.CreateRoleBinding(
		ctx, saName, want.namespace, want.group, want.roleRef,
	)
	return err
}

// removeStaleBindings deletes managed bindings for the service account that are
// not part of the desired state (dropped groups, removed group bindings, or
// bindings whose role drifted from the current spec).
func (s *authService) removeStaleBindings(
	ctx context.Context,
	saName string,
	desired map[string]desiredBinding,
) error {
	existingCluster, err := s.serviceAccountsSvc.GetClusterRoleBindings(ctx, saName)
	if err != nil {
		return err
	}
	for _, binding := range existingCluster {
		if _, ok := desired["cluster:"+binding.Name]; ok {
			continue
		}
		s.logger.Info("Removing stale ClusterRoleBinding", "serviceAccount", saName,
			"name", binding.Name, "role", binding.RoleRef.Name)
		if err := s.serviceAccountsSvc.DeleteClusterRoleBinding(ctx, binding.Name); err != nil {
			return err
		}
	}

	existingRole, err := s.serviceAccountsSvc.GetRoleBindings(ctx, saName)
	if err != nil {
		return err
	}
	for _, binding := range existingRole {
		if _, ok := desired["role:"+binding.Namespace+"/"+binding.Name]; ok {
			continue
		}
		s.logger.Info("Removing stale RoleBinding", "serviceAccount", saName,
			"name", binding.Name, "namespace", binding.Namespace, "role", binding.RoleRef.Name)
		if err := s.serviceAccountsSvc.DeleteRoleBinding(ctx, binding.Namespace, binding.Name); err != nil {
			return err
		}
	}

	return nil
}

func bindingMatchesCluster(binding rbacv1.ClusterRoleBinding, want desiredBinding) bool {
	return roleRefMatches(binding.RoleRef, want.roleRef) &&
		subjectsContain(binding.Subjects, want.subject)
}

func bindingMatchesRole(binding rbacv1.RoleBinding, want desiredBinding) bool {
	return roleRefMatches(binding.RoleRef, want.roleRef) &&
		subjectsContain(binding.Subjects, want.subject)
}

func roleRefMatches(current, want rbacv1.RoleRef) bool {
	return current.Name == want.Name &&
		current.Kind == want.Kind &&
		current.APIGroup == want.APIGroup
}

func subjectsContain(subjects []rbacv1.Subject, want rbacv1.Subject) bool {
	for _, subject := range subjects {
		if subject.Kind == want.Kind && subject.Name == want.Name &&
			subject.Namespace == want.Namespace {
			return true
		}
	}
	return false
}
