package authsvc_test

import (
	"context"
	"testing"
	"time"

	authsvc "github.com/froz42/kerbernetes/internal/services/auth"
	envsvc "github.com/froz42/kerbernetes/internal/services/env"
	ldapgroupbindingssvc "github.com/froz42/kerbernetes/internal/services/k8s/ldapgroupbindings"
	v1 "github.com/froz42/kerbernetes/k8s/api/rbac.kerbernetes.io/v1"
	fakecs "github.com/froz42/kerbernetes/k8s/generated/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

// TestBindingChangeTakesEffectWithinTwoSeconds is the A3/A4 end-to-end guard:
// it drives the real login path against an informer-backed binding service and
// asserts that a CRD modification/deletion becomes effective for subsequent
// logins well inside the 2 second budget.
func TestBindingChangeTakesEffectWithinTwoSeconds(t *testing.T) {
	if testing.Short() {
		t.Skip("informer freshness test skipped in -short mode")
	}

	logger := testLogger()
	api := fake.NewClientset()
	installTokenReactor(api)

	saSvc, err := serviceaccountssvcForEnv(envsvc.Env{
		TokenAudience: "https://kubernetes.default.svc.cluster.local",
		TokenDuration: 600,
	}, api)
	if err != nil {
		t.Fatalf("serviceaccounts: %v", err)
	}

	cs := fakecs.NewSimpleClientset()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	bindingSvc, err := ldapgroupbindingssvc.NewWithClientset(logger, cs, time.Second)
	if err != nil {
		t.Fatalf("bindings service: %v", err)
	}
	go func() { _ = bindingSvc.Start(ctx) }()
	syncCtx, syncCancel := context.WithTimeout(ctx, 5*time.Second)
	defer syncCancel()
	if err := bindingSvc.WaitForSync(syncCtx); err != nil {
		t.Fatalf("WaitForSync: %v", err)
	}

	dir := newSimulatedLDAP()
	userDN := "CN=heidi,OU=users,DC=example,DC=com"
	dir.addUser("heidi", userDN)
	dir.setGroups(userDN, groupA)

	auth := authsvc.NewWithDependencies(
		envsvc.Env{LDAPEnabled: true, Namespace: testNamespace},
		saSvc, bindingSvc, dir, testNamespace, logger,
	)

	client := cs.RbacKerbernetesV1().LdapGroupBindings()
	ctxBg := context.Background()

	// Seed the group binding via the API the informer watches.
	if _, err := client.Create(ctxBg,
		toBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)),
		metav1.CreateOptions{},
	); err != nil {
		t.Fatalf("create CRD: %v", err)
	}

	// Login until the binding is observed (bounded by the 2s budget).
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := auth.AuthAccount(ctxBg, "heidi"); err != nil {
			t.Fatalf("login: %v", err)
		}
		cluster, err := saSvc.GetClusterRoleBindings(ctxBg, "heidi")
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(cluster) == 1 && cluster[0].RoleRef.Name == clusterRoleA {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("binding not effective within 2s: %+v", cluster)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Update the CRD to a different role; access must follow within 2s.
	updated := toBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleB))
	if _, err := client.Update(ctxBg, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update CRD: %v", err)
	}
	waitForRole(t, auth, saSvc, "heidi", clusterRoleB, 2*time.Second)

	// Delete the CRD; the permission must disappear within 2s.
	if err := client.Delete(ctxBg, groupBindingA, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete CRD: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for {
		if _, err := auth.AuthAccount(ctxBg, "heidi"); err != nil {
			t.Fatalf("login: %v", err)
		}
		cluster, err := saSvc.GetClusterRoleBindings(ctxBg, "heidi")
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(cluster) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("binding not revoked within 2s: %+v", cluster)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func waitForRole(
	t *testing.T,
	auth authsvc.AuthService,
	saSvc serviceAccountsLister,
	username, role string,
	budget time.Duration,
) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for {
		if _, err := auth.AuthAccount(context.Background(), username); err != nil {
			t.Fatalf("login: %v", err)
		}
		cluster, err := saSvc.GetClusterRoleBindings(context.Background(), username)
		if err != nil {
			t.Fatalf("list: %v", err)
		}
		if len(cluster) == 1 && cluster[0].RoleRef.Name == role {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("role %q not effective within %s: %+v", role, budget, cluster)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func toBinding(name, groupDN string, items ...v1.LdapGroupBindingItem) *v1.LdapGroupBinding {
	return &v1.LdapGroupBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.LdapGroupBindingSpec{
			LdapGroupDN: groupDN,
			Bindings:    items,
		},
	}
}
