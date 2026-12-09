package authsvc_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	authsvc "github.com/froz42/kerbernetes/internal/services/auth"
	envsvc "github.com/froz42/kerbernetes/internal/services/env"
	ldapgroupbindingssvc "github.com/froz42/kerbernetes/internal/services/k8s/ldapgroupbindings"
	k8smodels "github.com/froz42/kerbernetes/internal/services/k8s/models"
	serviceaccountssvc "github.com/froz42/kerbernetes/internal/services/k8s/serviceaccounts"
	v1 "github.com/froz42/kerbernetes/k8s/api/rbac.kerbernetes.io/v1"
	"github.com/go-ldap/ldap/v3"
	authv1 "k8s.io/api/authentication/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	testNamespace = "kerbernetes"
	clusterRoleA  = "app-reader"
	clusterRoleB  = "app-writer"
	testRoleA     = "namespaced-reader"

	groupA        = "CN=app-readers,OU=groups,DC=example,DC=com"
	groupB        = "CN=app-writers,OU=groups,DC=example,DC=com"
	groupBindingA = "readers-binding"
	groupBindingB = "writers-binding"
)

// ---- Simulated LDAP directory ----

type simulatedLDAP struct {
	mu     sync.RWMutex
	users  map[string]string   // username -> DN
	groups map[string][]string // group DN -> member DNs
	fail   bool                // when true every lookup fails
	calls  int64
}

func newSimulatedLDAP() *simulatedLDAP {
	return &simulatedLDAP{
		users:  make(map[string]string),
		groups: make(map[string][]string),
	}
}

func (s *simulatedLDAP) addUser(username, dn string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.users[username] = dn
}

func (s *simulatedLDAP) removeUser(username string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.users, username)
}

func (s *simulatedLDAP) setGroups(userDN string, groupDNs ...string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for groupDN, members := range s.groups {
		s.groups[groupDN] = removeString(members, userDN)
	}
	for _, groupDN := range groupDNs {
		s.groups[groupDN] = appendUnique(s.groups[groupDN], userDN)
	}
}

func (s *simulatedLDAP) setFail(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail = fail
}

func (s *simulatedLDAP) GetUser(_ context.Context, username string) (*ldap.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.fail {
		return nil, ldap.NewError(ldap.LDAPResultUnavailable, nil)
	}
	dn, ok := s.users[username]
	if !ok {
		return nil, ldap.NewError(ldap.LDAPResultNoSuchObject, nil)
	}
	return &ldap.Entry{DN: dn}, nil
}

func (s *simulatedLDAP) GetUserGroups(_ context.Context, dn string) ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.fail {
		return nil, ldap.NewError(ldap.LDAPResultUnavailable, nil)
	}
	result := []string{}
	for groupDN, members := range s.groups {
		if containsString(members, dn) {
			result = append(result, groupDN)
		}
	}
	return result, nil
}

// ---- Simulated CRD store backing the bindings service ----

type bindingStore struct {
	mu      sync.RWMutex
	items   map[string]*v1.LdapGroupBinding
	version int
}

func newBindingStore() *bindingStore {
	return &bindingStore{items: make(map[string]*v1.LdapGroupBinding)}
}

func (s *bindingStore) put(binding *v1.LdapGroupBinding) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	s.items[binding.Name] = binding.DeepCopy()
}

func (s *bindingStore) remove(name string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	delete(s.items, name)
}

func (s *bindingStore) Start(ctx context.Context) error {
	<-ctx.Done()
	return nil
}

func (s *bindingStore) WaitForSync(ctx context.Context) error { return nil }

func (s *bindingStore) GetBindings() []*v1.LdapGroupBinding {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*v1.LdapGroupBinding, 0, len(s.items))
	for _, item := range s.items {
		result = append(result, item.DeepCopy())
	}
	return result
}

var _ ldapgroupbindingssvc.LdapGroupBindingService = (*bindingStore)(nil)

// ---- Harness ----

// testingT is the minimal surface shared by *testing.T and *testing.B.
type testingT interface {
	Helper()
	Fatalf(format string, args ...any)
}

type harness struct {
	t     testingT
	api   *fake.Clientset
	saSvc serviceaccountssvc.ServiceAccountsService
	auth  authsvc.AuthService
	store *bindingStore
	dir   *simulatedLDAP
}

func newHarness(t testingT) *harness {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{
		Level: slog.LevelError,
	}))

	api := fake.NewClientset()
	// The fake clientset has no implementation for the "token" subresource, so
	// emulate the API server's ServiceAccount token issuance here.
	installTokenReactor(api)
	saSvc, err := serviceaccountssvc.NewWithClientset(envsvc.Env{
		TokenAudience: "https://kubernetes.default.svc.cluster.local",
		TokenDuration: 600,
	}, api, testNamespace, logger)
	if err != nil {
		t.Fatalf("NewWithClientset: %v", err)
	}

	env := envsvc.Env{
		LDAPEnabled:   true,
		TokenAudience: "https://kubernetes.default.svc.cluster.local",
		TokenDuration: 600,
		Namespace:     testNamespace,
	}

	store := newBindingStore()
	dir := newSimulatedLDAP()

	return &harness{
		t:     t,
		api:   api,
		saSvc: saSvc,
		auth:  authsvc.NewWithDependencies(env, saSvc, store, dir, testNamespace, logger),
		store: store,
		dir:   dir,
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

func TestMain(m *testing.M) {
	// The informer's watch-list path waits for an initial-events bookmark that a
	// fake clientset never emits. Use the classic list+watch path in tests.
	if err := os.Setenv("KUBE_FEATURE_WatchListClient", "false"); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

func (h *harness) login(ctx context.Context, username string) (*k8smodels.Credentials, error) {
	return h.auth.AuthAccount(ctx, username)
}

func serviceaccountssvcForEnv(env envsvc.Env, api *fake.Clientset) (
	serviceaccountssvc.ServiceAccountsService, error,
) {
	return serviceaccountssvc.NewWithClientset(env, api, testNamespace, testLogger())
}

// serviceAccountsLister is the read surface used by freshness assertions.
type serviceAccountsLister interface {
	GetClusterRoleBindings(ctx context.Context, username string) ([]rbacv1.ClusterRoleBinding, error)
}

var _ serviceAccountsLister = serviceaccountssvc.ServiceAccountsService(nil)

// installTokenReactor makes the fake clientset answer ServiceAccount token
// requests the way the real API server does (a freshly minted bearer token).
func installTokenReactor(api *fake.Clientset) {
	api.PrependReactor("create", "serviceaccounts", func(action k8stesting.Action) (bool, runtime.Object, error) {
		sub := action.GetSubresource()
		if sub != "token" {
			return false, nil, nil
		}
		createAction, ok := action.(k8stesting.CreateAction)
		if !ok {
			return false, nil, nil
		}
		request, ok := createAction.GetObject().(*authv1.TokenRequest)
		if !ok {
			return false, nil, nil
		}
		result := request.DeepCopy()
		result.Status = authv1.TokenRequestStatus{
			Token:               "token-" + createAction.GetNamespace() + "-" + resourceName(createAction),
			ExpirationTimestamp: metav1.NewTime(time.Now().Add(10 * time.Minute)),
		}
		return true, result, nil
	})
}

// resourceName returns the name of the object targeted by a create action.
func resourceName(action k8stesting.Action) string {
	if named, ok := action.(interface{ GetName() string }); ok {
		return named.GetName()
	}
	if create, ok := action.(k8stesting.CreateActionImpl); ok {
		return create.Name
	}
	return ""
}

func (h *harness) clusterBindings(ctx context.Context, username string) map[string]string {
	h.t.Helper()
	bindings, err := h.saSvc.GetClusterRoleBindings(ctx, username)
	if err != nil {
		h.t.Fatalf("GetClusterRoleBindings: %v", err)
	}
	result := make(map[string]string, len(bindings))
	for _, b := range bindings {
		result[b.Name] = b.RoleRef.Name
	}
	return result
}

func (h *harness) roleBindings(ctx context.Context, username string) map[string]string {
	h.t.Helper()
	bindings, err := h.saSvc.GetRoleBindings(ctx, username)
	if err != nil {
		h.t.Fatalf("GetRoleBindings: %v", err)
	}
	result := make(map[string]string, len(bindings))
	for _, b := range bindings {
		result[b.Namespace+"/"+b.Name] = b.RoleRef.Name
	}
	return result
}

func (h *harness) expectClusterBindings(ctx context.Context, username string, want map[string]string) {
	h.t.Helper()
	got := h.clusterBindings(ctx, username)
	if len(got) != len(want) {
		h.t.Fatalf("cluster bindings = %v, want %v", got, want)
	}
	for name, role := range want {
		if got[name] != role {
			h.t.Fatalf("cluster binding %q = %q, want %q (all: %v)", name, got[name], role, got)
		}
	}
}

// ---- Object builders ----

func ldapGroupBinding(name, groupDN string, items ...v1.LdapGroupBindingItem) *v1.LdapGroupBinding {
	return &v1.LdapGroupBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.LdapGroupBindingSpec{
			LdapGroupDN: groupDN,
			Bindings:    items,
		},
	}
}

func clusterRoleItem(role string) v1.LdapGroupBindingItem {
	return v1.LdapGroupBindingItem{
		Kind: "ClusterRole", Name: role, ApiGroup: "rbac.authorization.k8s.io",
	}
}

func roleItem(role, namespace string) v1.LdapGroupBindingItem {
	return v1.LdapGroupBindingItem{
		Kind: "Role", Name: role, Namespace: namespace, ApiGroup: "rbac.authorization.k8s.io",
	}
}

func bindingName(username, group, role string) string {
	return "kerbernetes:" + username + ":" + group + ":" + role
}

func createOptions() metav1.CreateOptions {
	return metav1.CreateOptions{}
}

func staleClusterBinding(name, saName string) *rbacv1.ClusterRoleBinding {
	return &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{
			Name:   name,
			Labels: map[string]string{"kerbernetes.io/managed": "true"},
		},
		Subjects: []rbacv1.Subject{{
			Kind: "ServiceAccount", Name: saName, Namespace: testNamespace,
		}},
		RoleRef: rbacv1.RoleRef{
			APIGroup: "rbac.authorization.k8s.io",
			Kind:     "ClusterRole",
			Name:     "old-role",
		},
	}
}

func removeString(slice []string, target string) []string {
	out := slice[:0]
	for _, value := range slice {
		if value != target {
			out = append(out, value)
		}
	}
	return out
}

func appendUnique(slice []string, value string) []string {
	for _, existing := range slice {
		if existing == value {
			return slice
		}
	}
	return append(slice, value)
}

func containsString(slice []string, value string) bool {
	for _, existing := range slice {
		if existing == value {
			return true
		}
	}
	return false
}
