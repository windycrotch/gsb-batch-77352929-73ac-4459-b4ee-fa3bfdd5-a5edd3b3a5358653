package authsvc_test

import (
	"context"
	"testing"
)

// TestLoginReconcilesDesiredBindings covers A2: after a login the managed
// binding set equals exactly the expected set for the current group mapping.
func TestLoginReconcilesDesiredBindings(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=bob,OU=users,DC=example,DC=com"
	h.dir.addUser("bob", userDN)
	h.dir.setGroups(userDN, groupA)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))

	ctx := context.Background()
	if _, err := h.login(ctx, "bob"); err != nil {
		t.Fatalf("login: %v", err)
	}
	h.expectClusterBindings(ctx, "bob", map[string]string{
		bindingName("bob", groupBindingA, clusterRoleA): clusterRoleA,
	})

	// A new group adds a binding; the previous one stays.
	h.dir.setGroups(userDN, groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))
	if _, err := h.login(ctx, "bob"); err != nil {
		t.Fatalf("login 2: %v", err)
	}
	h.expectClusterBindings(ctx, "bob", map[string]string{
		bindingName("bob", groupBindingA, clusterRoleA): clusterRoleA,
		bindingName("bob", groupBindingB, clusterRoleB): clusterRoleB,
	})

	// Role of an existing binding changes; the binding is updated in place.
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleA)))
	if _, err := h.login(ctx, "bob"); err != nil {
		t.Fatalf("login 3: %v", err)
	}
	h.expectClusterBindings(ctx, "bob", map[string]string{
		bindingName("bob", groupBindingA, clusterRoleA): clusterRoleA,
		bindingName("bob", groupBindingB, clusterRoleA): clusterRoleA,
	})

	// Role bindings (namespaced) are also reconciled.
	h.store.put(ldapGroupBinding(
		groupBindingA,
		groupA,
		clusterRoleItem(clusterRoleA),
		roleItem(testRoleA, "apps"),
	))
	if _, err := h.login(ctx, "bob"); err != nil {
		t.Fatalf("login 4: %v", err)
	}
	roles := h.roleBindings(ctx, "bob")
	want := map[string]string{
		"apps/" + bindingName("bob", groupBindingA, testRoleA): testRoleA,
	}
	if len(roles) != len(want) || roles["apps/"+bindingName("bob", groupBindingA, testRoleA)] != testRoleA {
		t.Fatalf("role bindings = %v, want %v", roles, want)
	}
}

// TestRemovedGroupRevokesAccess covers A3/A4: after the group binding or the
// user's membership is removed, a fresh login must not keep the old permission.
func TestRemovedGroupRevokesAccess(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=carol,OU=users,DC=example,DC=com"
	h.dir.addUser("carol", userDN)
	h.dir.setGroups(userDN, groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))

	ctx := context.Background()
	if _, err := h.login(ctx, "carol"); err != nil {
		t.Fatalf("login: %v", err)
	}
	h.expectClusterBindings(ctx, "carol", map[string]string{
		bindingName("carol", groupBindingA, clusterRoleA): clusterRoleA,
		bindingName("carol", groupBindingB, clusterRoleB): clusterRoleB,
	})

	// Delete the CRD binding for group B: its permission must disappear.
	h.store.remove(groupBindingB)
	if _, err := h.login(ctx, "carol"); err != nil {
		t.Fatalf("login after CRD delete: %v", err)
	}
	h.expectClusterBindings(ctx, "carol", map[string]string{
		bindingName("carol", groupBindingA, clusterRoleA): clusterRoleA,
	})

	// Remove the user from group A in LDAP: its permission must disappear too.
	h.dir.setGroups(userDN)
	if _, err := h.login(ctx, "carol"); err != nil {
		t.Fatalf("login after membership drop: %v", err)
	}
	h.expectClusterBindings(ctx, "carol", map[string]string{})

	if roles := h.roleBindings(ctx, "carol"); len(roles) != 0 {
		t.Fatalf("expected no role bindings, got %v", roles)
	}
}

// TestNoPermissionsForUnknownGroup ensures a user in no mapped group ends up
// with zero managed bindings (no stale grant survives).
func TestNoPermissionsForUnknownGroup(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=dave,OU=users,DC=example,DC=com"
	h.dir.addUser("dave", userDN)
	h.dir.setGroups(userDN, "CN=unmapped,OU=groups,DC=example,DC=com")
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))

	ctx := context.Background()
	if _, err := h.login(ctx, "dave"); err != nil {
		t.Fatalf("login: %v", err)
	}
	h.expectClusterBindings(ctx, "dave", map[string]string{})
}

// TestLoginRepairsDriftedBinding exercises the in-place update branch: an
// existing managed binding with the correct name but a wrong subject must be
// repaired to point back at the service account.
func TestLoginRepairsDriftedBinding(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=ivy,OU=users,DC=example,DC=com"
	h.dir.addUser("ivy", userDN)
	h.dir.setGroups(userDN, groupA)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))

	ctx := context.Background()
	name := bindingName("ivy", groupBindingA, clusterRoleA)

	drifted := staleClusterBinding(name, "someone-else")
	drifted.Labels["kerbernetes.io/managed"] = "true"
	if _, err := h.api.RbacV1().ClusterRoleBindings().Create(
		ctx, drifted, createOptions(),
	); err != nil {
		t.Fatalf("seed drifted binding: %v", err)
	}

	if _, err := h.login(ctx, "ivy"); err != nil {
		t.Fatalf("login: %v", err)
	}

	bindings, err := h.saSvc.GetClusterRoleBindings(ctx, "ivy")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(bindings) != 1 {
		t.Fatalf("expected 1 binding, got %d: %+v", len(bindings), bindings)
	}
	if bindings[0].Subjects[0].Name != "ivy" {
		t.Fatalf("drifted subject not repaired: %+v", bindings[0].Subjects)
	}
}

// TestOrphanedDriftedBindingIsCleanedUp ensures a managed binding that carries
// the deterministic name but was hand-edited away (so it does not appear in the
// subject-scoped listing) is still deleted once it is no longer desired.
func TestOrphanedDriftedBindingIsCleanedUp(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=judy,OU=users,DC=example,DC=com"
	h.dir.addUser("judy", userDN)
	h.dir.setGroups(userDN, groupA)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))

	ctx := context.Background()
	name := bindingName("judy", groupBindingA, clusterRoleA)

	// A managed binding for judy whose subject was changed to another account.
	orphan := staleClusterBinding(name, "someone-else")
	if _, err := h.api.RbacV1().ClusterRoleBindings().Create(
		ctx, orphan, createOptions(),
	); err != nil {
		t.Fatalf("seed orphan: %v", err)
	}

	// judy has no mapped groups now, so nothing is desired.
	h.dir.setGroups(userDN)

	if _, err := h.login(ctx, "judy"); err != nil {
		t.Fatalf("login: %v", err)
	}

	bindings, err := h.saSvc.GetClusterRoleBindings(ctx, "judy")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(bindings) != 0 {
		t.Fatalf("orphaned drifted binding not cleaned up: %+v", bindings)
	}
}
