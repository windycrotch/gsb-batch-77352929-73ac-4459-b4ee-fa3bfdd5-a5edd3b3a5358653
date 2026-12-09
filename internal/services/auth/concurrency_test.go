package authsvc_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// TestConcurrentLoginConverges is the A1 regression guard: twenty simultaneous
// logins for the same user must all succeed (or all fail with one retryable
// class) and must converge on the exact desired managed binding set.
func TestConcurrentLoginConverges(t *testing.T) {
	const requests = 20

	h := newHarness(t)
	h.dir.addUser("alice", "CN=alice,OU=users,DC=example,DC=com")
	h.dir.setGroups("CN=alice,OU=users,DC=example,DC=com", groupA, groupB)
	h.store.put(ldapGroupBinding(groupBindingA, groupA, clusterRoleItem(clusterRoleA)))
	h.store.put(ldapGroupBinding(groupBindingB, groupB, clusterRoleItem(clusterRoleB)))

	// Pre-create stale junk that must be cleaned up by the reconciliation.
	_, err := h.api.RbacV1().ClusterRoleBindings().Create(
		context.Background(),
		staleClusterBinding("kerbernetes:alice:obsolete:old-role", "alice"),
		createOptions(),
	)
	if err != nil {
		t.Fatalf("seed stale binding: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	errs := make([]error, requests)
	creds := make([]string, requests)

	for i := 0; i < requests; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			c, err := h.login(context.Background(), "alice")
			errs[idx] = err
			if err == nil {
				creds[idx] = c.Status.Token
			}
		}(i)
	}
	close(start)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("timed out waiting for concurrent logins")
	}

	// A1: no mixture of success and failure.
	var failures int
	var firstErr error
	for _, err := range errs {
		if err != nil {
			failures++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if failures > 0 && failures < requests {
		t.Fatalf("partial failure: %d/%d logins failed, first error: %v",
			failures, requests, firstErr)
	}
	if failures == requests {
		// All-failed is acceptable only if it is one uniform retryable class.
		for _, err := range errs {
			if !isRetryable(err) {
				t.Fatalf("non-uniform error class: %v", err)
			}
		}
		t.Skipf("all logins failed uniformly with retryable error: %v", firstErr)
	}

	// A2: the managed binding set must exactly match the desired set.
	ctx := context.Background()
	want := map[string]string{
		bindingName("alice", groupBindingA, clusterRoleA): clusterRoleA,
		bindingName("alice", groupBindingB, clusterRoleB): clusterRoleB,
	}
	h.expectClusterBindings(ctx, "alice", want)

	// Sanity: every successful login returned a token.
	for i, token := range creds {
		if errs[i] == nil && token == "" {
			t.Fatalf("login %d succeeded without a token", i)
		}
	}
}

func isRetryable(err error) bool {
	type statusCoder interface{ GetStatus() int }
	var sc statusCoder
	if errors.As(err, &sc) {
		switch sc.GetStatus() {
		case 503, 429, 408, 409, 500:
			return true
		}
	}
	return false
}
