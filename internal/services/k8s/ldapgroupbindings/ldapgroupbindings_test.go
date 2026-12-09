package ldapgroupbindingssvc_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	ldapgroupbindingssvc "github.com/froz42/kerbernetes/internal/services/k8s/ldapgroupbindings"
	v1 "github.com/froz42/kerbernetes/k8s/api/rbac.kerbernetes.io/v1"
	fakecs "github.com/froz42/kerbernetes/k8s/generated/clientset/versioned/fake"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestMain(m *testing.M) {
	// The watch-list code path relies on an initial-events bookmark that a fake
	// clientset never emits, so use the classic list+watch path. The env-var
	// override must be set before client-go's feature gates initialize.
	if err := os.Setenv("KUBE_FEATURE_WatchListClient", "false"); err != nil {
		panic(err)
	}
	os.Exit(m.Run())
}

func newBinding(name, groupDN string) *v1.LdapGroupBinding {
	return &v1.LdapGroupBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1.LdapGroupBindingSpec{
			LdapGroupDN: groupDN,
			Bindings: []v1.LdapGroupBindingItem{
				{Kind: "ClusterRole", Name: "reader", ApiGroup: "rbac.authorization.k8s.io"},
			},
		},
	}
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelError}))
}

// TestCacheReflectsCreateUpdateDelete covers A3 at the informer layer: a CRD
// create, update and delete must be observed by GetBindings quickly (well within
// the 2-second freshness budget) and must never expose the previous state.
func TestCacheReflectsCreateUpdateDelete(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := fakecs.NewSimpleClientset()
	svc, err := ldapgroupbindingssvc.NewWithClientset(testLogger(), cs, 500*time.Millisecond)
	if err != nil {
		t.Fatalf("NewWithClientset: %v", err)
	}

	go func() {
		if err := svc.Start(ctx); err != nil {
			t.Errorf("Start: %v", err)
		}
	}()
	if err := svc.WaitForSync(ctx); err != nil {
		t.Fatalf("WaitForSync: %v", err)
	}

	client := cs.RbacKerbernetesV1().LdapGroupBindings()

	// Create.
	if _, err := client.Create(ctx, newBinding("g1", "group-1"), metav1.CreateOptions{}); err != nil {
		t.Fatalf("create: %v", err)
	}
	waitFor(t, svc, func(b []*v1.LdapGroupBinding) bool {
		return len(b) == 1 && b[0].Spec.LdapGroupDN == "group-1"
	})

	// Update: point the same binding at a different group.
	updated := newBinding("g1", "group-2")
	if _, err := client.Update(ctx, updated, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("update: %v", err)
	}
	waitFor(t, svc, func(b []*v1.LdapGroupBinding) bool {
		return len(b) == 1 && b[0].Spec.LdapGroupDN == "group-2"
	})

	// Delete.
	if err := client.Delete(ctx, "g1", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	waitFor(t, svc, func(b []*v1.LdapGroupBinding) bool {
		return len(b) == 0
	})
}

// TestGetBindingsIsDetached guards the shared-slice hazard: mutating the value
// returned by GetBindings must not corrupt the cache for the next caller.
func TestGetBindingsIsDetached(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cs := fakecs.NewSimpleClientset(newBinding("g1", "group-1"))
	svc, err := ldapgroupbindingssvc.NewWithClientset(testLogger(), cs, time.Second)
	if err != nil {
		t.Fatalf("NewWithClientset: %v", err)
	}
	go func() { _ = svc.Start(ctx) }()
	if err := svc.WaitForSync(ctx); err != nil {
		t.Fatalf("WaitForSync: %v", err)
	}

	first := svc.GetBindings()
	if len(first) != 1 {
		t.Fatalf("expected 1 binding, got %d", len(first))
	}
	first[0].Spec.LdapGroupDN = "corrupted"

	second := svc.GetBindings()
	if len(second) != 1 || second[0].Spec.LdapGroupDN != "group-1" {
		t.Fatalf("cache was mutated through the snapshot: %+v", second)
	}
}

func waitFor(
	t *testing.T,
	svc ldapgroupbindingssvc.LdapGroupBindingService,
	cond func([]*v1.LdapGroupBinding) bool,
) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond(svc.GetBindings()) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("condition not met within 2s; last snapshot: %+v", svc.GetBindings())
}
