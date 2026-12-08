package topology

import (
	"errors"
	"sync"
	"testing"
)

func mustRegister(t *testing.T, r *ClusterRegistry, name string, connID uint64) NodeInfo {
	t.Helper()
	info, replaced, err := r.RegisterNode(name, connID, "127.0.0.1:1")
	if err != nil {
		t.Fatalf("RegisterNode(%s, conn=%d) error: %v", name, connID, err)
	}
	if len(replaced) != 0 {
		t.Fatalf("first registration of %s must not replace sessions, got %d", name, len(replaced))
	}
	return info
}

func TestRegistry_FirstRegistrationAllocatesMonotonicIDs(t *testing.T) {
	r := NewClusterRegistry()
	a := mustRegister(t, r, "node-a", 1)
	b := mustRegister(t, r, "node-b", 2)

	if a.NodeID != ClusterStartingNodeID || a.Epoch != 1 || a.ConnID != 1 {
		t.Fatalf("unexpected first session: %+v", a)
	}
	if b.NodeID != ClusterStartingNodeID+1 || b.Epoch != 2 {
		t.Fatalf("second session should get fresh id/epoch: %+v", b)
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func TestRegistry_RegisterNamesAndLookup(t *testing.T) {
	r := NewClusterRegistry()
	info := mustRegister(t, r, "node-a", 1)

	specs := []NameSpec{{Name: "svc.x", SvcID: 1001}, {Name: "svc.y", SvcID: 1002}}
	bindings, displaced, err := r.RegisterNames("node-a", 1, specs)
	if err != nil {
		t.Fatalf("RegisterNames: %v", err)
	}
	if len(bindings) != 2 || len(displaced) != 0 {
		t.Fatalf("expected 2 committed, 0 displaced, got %d/%d", len(bindings), len(displaced))
	}
	if r.CountNames() != 2 {
		t.Fatalf("CountNames=%d want 2", r.CountNames())
	}

	b, ok := r.LookupName("svc.x")
	if !ok {
		t.Fatal("svc.x not found")
	}
	if b.NodeID != info.NodeID || b.Epoch != info.Epoch || b.ConnID != 1 || b.SvcID != 1001 || b.NodeName != "node-a" {
		t.Fatalf("binding mismatch: %+v", b)
	}
	if _, ok := r.LookupName("missing"); ok {
		t.Fatal("missing name must not resolve")
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func TestRegistry_DisconnectReclaimsAllNames(t *testing.T) {
	r := NewClusterRegistry()
	mustRegister(t, r, "node-a", 1)
	_, _, _ = r.RegisterNames("node-a", 1, []NameSpec{
		{Name: "n1"}, {Name: "n2"}, {Name: "n3"},
	})

	res := r.CloseConnection(1)
	if !res.WasCurrent {
		t.Fatal("close of current conn must be current")
	}
	if len(res.Removed) != 3 {
		t.Fatalf("expected 3 removed bindings, got %d", len(res.Removed))
	}
	if r.CountNodes() != 0 || r.CountNames() != 0 {
		t.Fatalf("after close nodes=%d names=%d want 0/0", r.CountNodes(), r.CountNames())
	}
	for _, n := range []string{"n1", "n2", "n3"} {
		if _, ok := r.LookupName(n); ok {
			t.Fatalf("name %s still queryable after disconnect", n)
		}
	}
	// Repeated close is a safe no-op.
	if res2 := r.CloseConnection(1); res2.WasCurrent {
		t.Fatal("second close must be a stale no-op")
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func TestRegistry_ReconnectSupersedesOldSessionAndFencesStaleClose(t *testing.T) {
	r := NewClusterRegistry()

	old := mustRegister(t, r, "node-a", 10)
	if _, _, err := r.RegisterNames("node-a", 10, []NameSpec{{Name: "svc.a", SvcID: 1}}); err != nil {
		t.Fatal(err)
	}

	// New connection registers the same node name while the old conn is still
	// tracked (the disconnect/reconnect cross race, ordering: register first).
	fresh, replaced, err := r.RegisterNode("node-a", 11, "127.0.0.1:2")
	if err != nil {
		t.Fatal(err)
	}
	if len(replaced) != 1 || replaced[0].Name != "svc.a" {
		t.Fatalf("old names must be atomically replaced, got %+v", replaced)
	}
	if fresh.NodeID == old.NodeID {
		t.Fatalf("reconnect must get a fresh node id: old=%d new=%d", old.NodeID, fresh.NodeID)
	}
	if fresh.Epoch <= old.Epoch {
		t.Fatalf("epoch must advance: old=%d new=%d", old.Epoch, fresh.Epoch)
	}
	if r.CountNodes() != 1 {
		t.Fatalf("same node name must map to exactly one session, got %d", r.CountNodes())
	}
	if r.CountNames() != 0 {
		t.Fatalf("old names must be gone after supersede, got %d", r.CountNames())
	}

	// The stale close event for the OLD connection must not tear down the new
	// session.
	stale := r.CloseConnection(10)
	if stale.WasCurrent {
		t.Fatal("close of superseded conn must be ignored")
	}
	if r.CountNodes() != 1 {
		t.Fatal("new session must survive the stale close")
	}

	// A delayed name registration on the old connection is fenced.
	if _, _, err := r.RegisterNames("node-a", 10, []NameSpec{{Name: "late", SvcID: 9}}); !errors.Is(err, ErrFencedConnection) {
		t.Fatalf("old-conn RegisterNames error=%v want ErrFencedConnection", err)
	}

	// New session re-registers its names.
	bindings, _, err := r.RegisterNames("node-a", 11, []NameSpec{{Name: "svc.a", SvcID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 1 || bindings[0].NodeID != fresh.NodeID || bindings[0].Epoch != fresh.Epoch {
		t.Fatalf("new binding must use new session: %+v", bindings[0])
	}
	b, ok := r.LookupName("svc.a")
	if !ok || b.NodeID != fresh.NodeID || b.Epoch != fresh.Epoch {
		t.Fatalf("lookup must resolve to new session: %+v ok=%v", b, ok)
	}

	// Old node number no longer routes; old epoch is fenced even if queried.
	if _, ok := r.ResolveForward(old.NodeID, old.Epoch); ok {
		t.Fatal("old session must not resolve for forwarding")
	}
	if _, ok := r.ResolveForward(fresh.NodeID, old.Epoch); ok {
		t.Fatal("stale epoch must be rejected against the new session")
	}
	if info, ok := r.ResolveForward(fresh.NodeID, fresh.Epoch); !ok || info.ConnID != 11 {
		t.Fatalf("new session must resolve: %+v ok=%v", info, ok)
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func TestRegistry_CloseBeforeRegisterConverges(t *testing.T) {
	r := NewClusterRegistry()
	mustRegister(t, r, "node-a", 1)
	_, _, _ = r.RegisterNames("node-a", 1, []NameSpec{{Name: "svc.a"}})

	// Ordering: old close processed first, then reconnect register.
	res := r.CloseConnection(1)
	if !res.WasCurrent || len(res.Removed) != 1 {
		t.Fatalf("unexpected close result: %+v", res)
	}
	fresh, replaced, err := r.RegisterNode("node-a", 2, "127.0.0.1:3")
	if err != nil {
		t.Fatal(err)
	}
	if len(replaced) != 0 {
		t.Fatalf("nothing to replace after clean close, got %d", len(replaced))
	}
	if fresh.NodeID == ClusterStartingNodeID {
		t.Fatal("id must not be recycled")
	}
	_, _, err = r.RegisterNames("node-a", 2, []NameSpec{{Name: "svc.a"}})
	if err != nil {
		t.Fatal(err)
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func TestRegistry_SameConnReregisterIsIdempotent(t *testing.T) {
	r := NewClusterRegistry()
	a := mustRegister(t, r, "node-a", 1)
	b, replaced, err := r.RegisterNode("node-a", 1, "127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	if len(replaced) != 0 || b.NodeID != a.NodeID || b.Epoch != a.Epoch {
		t.Fatalf("same-conn re-register must be idempotent: a=%+v b=%+v repl=%d", a, b, len(replaced))
	}
}

func TestRegistry_ShutdownRejectsRegistration(t *testing.T) {
	r := NewClusterRegistry()
	r.MarkClosing()
	if _, _, err := r.RegisterNode("n", 1, ""); !errors.Is(err, ErrRegistryClosed) {
		t.Fatalf("err=%v want ErrRegistryClosed", err)
	}
	if _, _, err := r.RegisterNames("n", 1, nil); !errors.Is(err, ErrRegistryClosed) {
		t.Fatalf("name reg err=%v want ErrRegistryClosed", err)
	}
}

// TestRegistry_ConcurrentRegisterCloseCross hammers the exact cross scenario
// with many node names and interleaved register/close calls. Every iteration
// ends with a definitive winner registration and the invariants must hold.
func TestRegistry_ConcurrentRegisterCloseCross(t *testing.T) {
	r := NewClusterRegistry()

	const names = 24
	const rounds = 40
	var wg sync.WaitGroup

	// Pre-seed every name with an "old" session on conn 1000+i.
	for i := 0; i < names; i++ {
		name := crossName(i)
		oldConn := uint64(1000 + i)
		mustRegister(t, r, name, oldConn)
		_, _, err := r.RegisterNames(name, oldConn, []NameSpec{{Name: name + "-svc", SvcID: uint64(i)}})
		if err != nil {
			t.Fatal(err)
		}
	}

	start := make(chan struct{})
	for i := 0; i < names; i++ {
		name := crossName(i)
		oldConn := uint64(1000 + i)
		newConn := uint64(2000 + i)
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			for round := 0; round < rounds; round++ {
				// New connection registration (supersedes whatever is current).
				_, _, _ = r.RegisterNode(name, newConn+uint64(round*100), "addr")
				_, _, _ = r.RegisterNames(name, newConn+uint64(round*100),
					[]NameSpec{{Name: name + "-svc", SvcID: uint64(round)}})
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			for round := 0; round < rounds; round++ {
				// Old/new connection close events, including stale ones.
				r.CloseConnection(oldConn)
				r.CloseConnection(newConn + uint64(round*100))
			}
		}()
	}
	close(start)
	wg.Wait()

	// Converge: one final definitive registration per name on a fresh conn.
	for i := 0; i < names; i++ {
		name := crossName(i)
		winnerConn := uint64(9000 + i)
		info, _, err := r.RegisterNode(name, winnerConn, "addr")
		if err != nil {
			t.Fatalf("final register %s: %v", name, err)
		}
		if _, _, err := r.RegisterNames(name, winnerConn, []NameSpec{{Name: name + "-svc", SvcID: 777}}); err != nil {
			t.Fatalf("final names %s: %v", name, err)
		}
		b, ok := r.LookupName(name + "-svc")
		if !ok {
			t.Fatalf("%s-svc missing after convergence", name)
		}
		if b.ConnID != winnerConn || b.NodeID != info.NodeID || b.Epoch != info.Epoch {
			t.Fatalf("%s binding did not converge to winner: %+v vs %+v", name, b, info)
		}
	}

	if r.CountNodes() != names {
		t.Fatalf("after convergence nodes=%d want %d", r.CountNodes(), names)
	}
	if r.CountNames() != names {
		t.Fatalf("after convergence names=%d want %d", r.CountNames(), names)
	}
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems after cross stress:\n%v", joinProblems(problems))
	}
}

// TestRegistry_ConcurrentLookupWhileReclaim runs readers concurrently with
// reclamation to ensure the RWMutex path never races or returns torn state.
func TestRegistry_ConcurrentLookupWhileReclaim(t *testing.T) {
	r := NewClusterRegistry()
	for i := 0; i < 50; i++ {
		name := "n" + itoa(uint64(i))
		info := mustRegister(t, r, name, uint64(i+1))
		_, _, _ = r.RegisterNames(name, info.ConnID, []NameSpec{{Name: name}})
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				for i := 0; i < 50; i++ {
					_, _ = r.LookupName("n" + itoa(uint64(i)))
				}
			}
		}()
	}
	for i := 0; i < 50; i++ {
		r.CloseConnection(uint64(i + 1))
	}
	close(stop)
	wg.Wait()
	if r.CountNames() != 0 {
		t.Fatalf("all names should be reclaimed, got %d", r.CountNames())
	}
}

func TestRegistry_NameConflictDisplacesPreviousOwner(t *testing.T) {
	r := NewClusterRegistry()
	a := mustRegister(t, r, "node-a", 1)
	if _, _, err := r.RegisterNames("node-a", 1, []NameSpec{{Name: "shared", SvcID: 1}}); err != nil {
		t.Fatal(err)
	}
	b := mustRegister(t, r, "node-b", 2)
	committed, displaced, err := r.RegisterNames("node-b", 2, []NameSpec{{Name: "shared", SvcID: 2}})
	if err != nil {
		t.Fatal(err)
	}
	if len(committed) != 1 || committed[0].NodeName != "node-b" {
		t.Fatalf("committed=%+v", committed)
	}
	if len(displaced) != 1 || displaced[0].NodeName != "node-a" {
		t.Fatalf("displaced=%+v want node-a binding", displaced)
	}
	got, ok := r.LookupName("shared")
	if !ok || got.NodeName != "node-b" || got.NodeID != b.NodeID {
		t.Fatalf("shared must resolve to node-b: %+v ok=%v", got, ok)
	}
	// The displaced owner's session no longer tracks the name.
	infoA, _ := r.SessionByConn(1)
	for _, bnd := range infoA.Names {
		if bnd.Name == "shared" {
			t.Fatal("node-a session still owns displaced name")
		}
	}
	_ = a
	if problems := r.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency problems: %v", problems)
	}
}

func crossName(i int) string { return "cross-node-" + itoa(uint64(i)) }

func joinProblems(ps []string) string {
	out := ""
	for _, p := range ps {
		out += "  - " + p + "\n"
	}
	return out
}
