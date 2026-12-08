package presence

import (
	"fmt"
	"sync"
	"testing"
)

func TestRegistryConnectDisconnectUniqueness(t *testing.T) {
	r := NewRegistry()

	// Same email through several connection ids must appear exactly once.
	for _, conn := range []string{"c1", "c2", "c3"} {
		snap := r.Connect("alice@example.com", conn)
		if len(snap) != 1 || snap[0] != "alice@example.com" {
			t.Fatalf("unexpected snapshot after connect: %v", snap)
		}
	}
	if got := r.Count(); got != 1 {
		t.Fatalf("Count = %d, want 1 unique email", got)
	}
	if got := r.ConnectionCount("alice@example.com"); got != 3 {
		t.Fatalf("ConnectionCount = %d, want 3", got)
	}

	// Closing two of three connections keeps the email online.
	r.Disconnect("alice@example.com", "c1")
	r.Disconnect("alice@example.com", "c2")
	if !r.Has("alice@example.com") || r.ConnectionCount("alice@example.com") != 1 {
		t.Fatal("email must remain while one connection is alive")
	}

	// Closing the last connection removes the email.
	snap := r.Disconnect("alice@example.com", "c3")
	if len(snap) != 0 || r.Count() != 0 || r.Has("alice@example.com") {
		t.Fatalf("email should be removed after last disconnect: %v", snap)
	}

	// Removing an unknown connection is a no-op and must not panic.
	snap = r.Disconnect("ghost@example.com", "nope")
	if len(snap) != 0 {
		t.Fatalf("unexpected snapshot for unknown email: %v", snap)
	}
}

func TestRegistrySnapshotSortedAndIndependent(t *testing.T) {
	r := NewRegistry()
	for _, email := range []string{"zeta@x", "alpha@x", "mid@x"} {
		r.Connect(email, "conn-"+email)
	}
	got := r.Snapshot()
	want := []string{"alpha@x", "mid@x", "zeta@x"}
	if len(got) != len(want) {
		t.Fatalf("snapshot = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("snapshot not sorted: %v want %v", got, want)
		}
	}
	// Mutating the returned slice must not affect the registry.
	got[0] = "mutated"
	if r.Snapshot()[0] != "alpha@x" {
		t.Fatal("Snapshot returned an alias to internal state")
	}
}

// TestRegistryConcurrentChurn hammers the registry with concurrent
// connect/disconnect for many emails and connection ids. Run with -race.
func TestRegistryConcurrentChurn(t *testing.T) {
	r := NewRegistry()
	const emails = 50
	const goroutines = 16
	const iterations = 200

	var wg sync.WaitGroup
	for g := 0; g < goroutines; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				email := fmt.Sprintf("user-%02d@example.test", (g+i)%emails)
				connID := fmt.Sprintf("g%d-i%d", g, i)
				r.Connect(email, connID)
				// Every snapshot must be duplicate-free and sorted.
				snap := r.Snapshot()
				seen := make(map[string]struct{}, len(snap))
				for _, e := range snap {
					if _, dup := seen[e]; dup {
						t.Errorf("duplicate email %q in snapshot %v", e, snap)
						return
					}
					seen[e] = struct{}{}
				}
				r.Disconnect(email, connID)
			}
		}(g)
	}
	wg.Wait()

	// Every connection registered in the churn was also disconnected, so the
	// registry must be empty (each conn id is unique per (g,i)).
	if r.Count() != 0 {
		t.Fatalf("registry Count = %d after churn, want 0; snapshot=%v", r.Count(), r.Snapshot())
	}
}

// TestRegistryReconnectSameEmail verifies that a disconnect of the old socket
// followed by a connect of a new socket for the same email converges to one
// entry (the reconnect scenario at the registry level).
func TestRegistryReconnectSameEmail(t *testing.T) {
	r := NewRegistry()
	r.Connect("user@example.test", "old-socket")
	r.Disconnect("user@example.test", "old-socket")
	if r.Has("user@example.test") {
		t.Fatal("email should be gone after old socket closed")
	}
	r.Connect("user@example.test", "new-socket")
	snap := r.Snapshot()
	if len(snap) != 1 || snap[0] != "user@example.test" {
		t.Fatalf("reconnect roster = %v", snap)
	}
	if r.ConnectionCount("user@example.test") != 1 {
		t.Fatal("reconnected email should have exactly one connection")
	}
}
