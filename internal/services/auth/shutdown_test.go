package authsvc_test

import (
	"context"
	"sync"
	"testing"
	"time"
)

// TestShutdownWaitsForInflightLogins covers A5: while a login is mid-flight,
// shutdown must let it finish (or fail it explicitly) rather than interrupt the
// reconciliation and leave half-created bindings.
func TestShutdownWaitsForInflightLogins(t *testing.T) {
	h := newHarness(t)
	userDN := "CN=erin,OU=users,DC=example,DC=com"
	h.dir.addUser("erin", userDN)
	h.dir.setGroups(userDN, groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))

	ctx := context.Background()

	// Start a login and, concurrently, request shutdown. The login must be
	// admitted (already in-flight) and complete, and a new one must be refused.
	var wg sync.WaitGroup
	var loginErr error
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, loginErr = h.login(ctx, "erin")
	}()

	// Give the login a moment to enter the in-flight section.
	time.Sleep(20 * time.Millisecond)

	shutdownCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- h.auth.BeginShutdown(shutdownCtx)
	}()

	// A login that arrives after draining started must be rejected explicitly.
	time.Sleep(10 * time.Millisecond)
	_, postErr := h.login(ctx, "erin")
	if postErr == nil {
		t.Fatal("login admitted after shutdown began")
	}
	if !isRetryable(postErr) {
		t.Fatalf("post-shutdown error is not retryable: %v", postErr)
	}

	wg.Wait()
	if loginErr != nil {
		t.Fatalf("in-flight login failed during shutdown: %v", loginErr)
	}

	if err := <-shutdownDone; err != nil {
		t.Fatalf("BeginShutdown: %v", err)
	}

	// The in-flight login must have finished its reconciliation atomically: the
	// managed set is exactly the desired set, with no half-created leftovers.
	h.expectClusterBindings(ctx, "erin", map[string]string{
		bindingName("erin", groupBindingA, clusterRoleA): clusterRoleA,
		bindingName("erin", groupBindingB, clusterRoleB): clusterRoleB,
	})
}
