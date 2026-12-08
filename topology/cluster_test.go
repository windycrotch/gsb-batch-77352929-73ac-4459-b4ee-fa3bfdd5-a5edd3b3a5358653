package topology_test

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/sydnash/lotou/topology"
)

// ---- test helpers ---------------------------------------------------------

type forwardRecorder struct {
	mu     sync.Mutex
	msgs   []*topology.ForwardMessage
	signal chan *topology.ForwardMessage
}

func newForwardRecorder(buf int) *forwardRecorder {
	return &forwardRecorder{signal: make(chan *topology.ForwardMessage, buf)}
}

func (r *forwardRecorder) handler() func(*topology.ForwardMessage) {
	return func(m *topology.ForwardMessage) {
		r.mu.Lock()
		r.msgs = append(r.msgs, m)
		r.mu.Unlock()
		select {
		case r.signal <- m:
		default:
		}
	}
}

func (r *forwardRecorder) wait(t *testing.T, timeout time.Duration, wantPayload string) *topology.ForwardMessage {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case m := <-r.signal:
			if string(m.Payload) == wantPayload {
				return m
			}
		case <-deadline.C:
			r.mu.Lock()
			defer r.mu.Unlock()
			t.Fatalf("timed out waiting for forward payload %q; got %d messages", wantPayload, len(r.msgs))
			return nil
		}
	}
}

func (r *forwardRecorder) hasPayload(want string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.msgs {
		if string(m.Payload) == want {
			return true
		}
	}
	return false
}

// drainRecorder discards all currently queued delivery signals.
func drainRecorder(r *forwardRecorder) {
	for {
		select {
		case <-r.signal:
		default:
			return
		}
	}
}

type nameEventRecorder struct {
	signal chan topology.NameEvent
}

func newNameEventRecorder(buf int) *nameEventRecorder {
	return &nameEventRecorder{signal: make(chan topology.NameEvent, buf)}
}

func (r *nameEventRecorder) handler() func(topology.NameEvent) {
	return func(ev topology.NameEvent) {
		select {
		case r.signal <- ev:
		default:
		}
	}
}

func startTestMaster(t *testing.T) *topology.ClusterMaster {
	t.Helper()
	m := topology.NewClusterMaster("127.0.0.1:0")
	if err := m.Start(); err != nil {
		t.Fatalf("start master: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = m.Shutdown(ctx)
	})
	return m
}

func newTestNode(t *testing.T, addr, name string, rec *forwardRecorder, nameRec *nameEventRecorder) *topology.ClusterNode {
	t.Helper()
	cfg := topology.ClusterNodeConfig{
		MasterAddr: addr,
		NodeName:   name,
	}
	if rec != nil {
		cfg.OnForward = rec.handler()
	}
	if nameRec != nil {
		cfg.OnNameEvent = nameRec.handler()
	}
	n := topology.NewClusterNode(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := n.ConnectAndRegister(ctx); err != nil {
		t.Fatalf("node %s connect/register: %v", name, err)
	}
	t.Cleanup(func() { _ = n.Close() })
	return n
}

func registerNames(t *testing.T, n *topology.ClusterNode, names []string) []topology.NameBinding {
	t.Helper()
	specs := make([]topology.NameSpec, 0, len(names))
	for i, name := range names {
		specs = append(specs, topology.NameSpec{Name: name, SvcID: uint64(1000 + i)})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	bindings, err := n.RegisterNames(ctx, specs)
	if err != nil {
		t.Fatalf("node %s register names %v: %v", n.NodeName(), names, err)
	}
	return bindings
}

func waitFor(tb testing.TB, timeout time.Duration, cond func() bool, msg string) {
	tb.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	tb.Fatalf("condition not met within %v: %s", timeout, msg)
}

func lookupMust(t *testing.T, n *topology.ClusterNode, name string) topology.NameBinding {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, ok, err := n.LookupName(ctx, name)
	if err != nil {
		t.Fatalf("lookup %s: %v", name, err)
	}
	if !ok {
		t.Fatalf("lookup %s returned not found", name)
	}
	return b
}

func lookupMissing(t *testing.T, n *topology.ClusterNode, name string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, ok, err := n.LookupName(ctx, name)
	if err != nil {
		t.Fatalf("lookup %s: %v", name, err)
	}
	if ok {
		t.Fatalf("lookup %s unexpectedly found", name)
	}
}

// ---- scenarios -------------------------------------------------------------

func TestCluster_NormalRegisterLookupForward(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()

	recA := newForwardRecorder(64)
	nodeA := newTestNode(t, addr, "node-a", recA, nil)
	registerNames(t, nodeA, []string{"svc.a1", "svc.a2"})

	recB := newForwardRecorder(64)
	nodeB := newTestNode(t, addr, "node-b", recB, nil)
	registerNames(t, nodeB, []string{"svc.b1"})

	waitFor(t, 2*time.Second, func() bool { return m.Registry().CountNames() == 3 }, "3 names indexed")

	binding := lookupMust(t, nodeB, "svc.a1")
	sessA, _ := nodeA.Session()
	if binding.NodeName != "node-a" || binding.NodeID != sessA.NodeID ||
		binding.Epoch != sessA.Epoch || binding.ConnID != sessA.ConnID {
		t.Fatalf("binding %+v does not match node-a session %+v", binding, sessA)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := nodeB.SendForward(ctx, binding, 4242, []byte("hello-a")); err != nil {
		t.Fatalf("send forward: %v", err)
	}
	msg := recA.wait(t, 2*time.Second, "hello-a")
	if msg.SrcNodeName != "node-b" || msg.SrcNodeID != nodeB.NodeID() {
		t.Fatalf("forward source identity wrong: %+v", msg)
	}
	if msg.DstSvcID != 4242 {
		t.Fatalf("DstSvcID=%d want 4242", msg.DstSvcID)
	}

	lookupMissing(t, nodeB, "does-not-exist")

	if err := nodeB.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if problems := m.Registry().CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency: %v", problems)
	}
}

func TestCluster_DisconnectReclaimsAllNamesWithin1s(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()

	eventRec := newNameEventRecorder(64)
	witness := newTestNode(t, addr, "witness", nil, eventRec)

	recA := newForwardRecorder(256)
	nodeA := newTestNode(t, addr, "node-a", recA, nil)
	names := []string{"svc-a-0", "svc-a-1", "svc-a-2", "svc-a-3", "svc-a-4"}
	registerNames(t, nodeA, names)

	// Witness must receive the batch NameAdd broadcast.
	gotAdds := 0
	deadline := time.After(2 * time.Second)
	for gotAdds < len(names) {
		select {
		case ev := <-eventRec.signal:
			if ev.Added {
				gotAdds += len(ev.Bindings)
			}
		case <-deadline:
			t.Fatalf("witness only saw %d name adds, want %d", gotAdds, len(names))
		}
	}

	oldBinding := lookupMust(t, witness, "svc-a-2")

	// Simulate the network jitter: drop the TCP connection abruptly.
	reclaimStart := time.Now()
	nodeA.SimulateNetworkDrop()

	// Every name must become unqueryable and the session must vanish.
	waitFor(t, time.Second, func() bool {
		for _, name := range names {
			if _, ok := m.Registry().LookupName(name); ok {
				return false
			}
		}
		return m.Registry().CountNodes() == 1 // witness remains
	}, "all node-a names reclaimed")
	reclaimElapsed := time.Since(reclaimStart)
	if reclaimElapsed > time.Second {
		t.Fatalf("reclaim took %v, exceeds 1s SLA", reclaimElapsed)
	}
	t.Logf("reclaim of %d names took %v", len(names), reclaimElapsed)

	// Witness must receive the NameDeleted batch.
	var deleted []topology.NameBinding
	delDeadline := time.After(2 * time.Second)
	for len(deleted) < len(names) {
		select {
		case ev := <-eventRec.signal:
			if !ev.Added {
				deleted = append(deleted, ev.Bindings...)
			}
		case <-delDeadline:
			t.Fatalf("witness saw %d deletions, want %d", len(deleted), len(names))
		}
	}
	if len(deleted) != len(names) {
		t.Fatalf("deletion batch has %d bindings want %d", len(deleted), len(names))
	}

	// Query through the RPC path as well.
	for _, name := range names {
		lookupMissing(t, witness, name)
	}

	// A forward to the stale binding must be rejected, never delivered.
	before := witness.RejectedForwardCount()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := witness.SendForward(ctx, oldBinding, 1, []byte("to-dead-node")); err != nil {
		t.Fatalf("stale forward write: %v", err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return witness.RejectedForwardCount() > before
	}, "master rejects forward to disconnected session")
	if recA.hasPayload("to-dead-node") {
		t.Fatal("message to disconnected node was delivered somewhere")
	}

	if problems := m.Registry().CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency: %v", problems)
	}
}

func TestCluster_ReconnectRecoveryFreshIDsNoMix(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()

	eventRec := newNameEventRecorder(128)
	witness := newTestNode(t, addr, "witness", nil, eventRec)

	recA := newForwardRecorder(256)
	nodeA := newTestNode(t, addr, "node-a", recA, nil)
	names := []string{"svc-rec-0", "svc-rec-1", "svc-rec-2"}
	registerNames(t, nodeA, names)

	oldSess, _ := nodeA.Session()
	oldBinding := lookupMust(t, witness, names[1])

	// Sanity: delivery works before the fault.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := witness.SendForward(ctx, oldBinding, 7, []byte("before-fault")); err != nil {
		t.Fatal(err)
	}
	recA.wait(t, 2*time.Second, "before-fault")

	// Fault: drop the connection and wait for reclamation.
	nodeA.SimulateNetworkDrop()
	waitFor(t, time.Second, func() bool {
		_, ok := m.Registry().ResolveForward(oldSess.NodeID, oldSess.Epoch)
		return !ok
	}, "old session reclaimed")

	// Clear any delivered messages so the post-reconnect assertion is exact.
	drainRecorder(recA)

	// Reconnect the SAME node object with the same node name and re-register.
	newSpecs := []topology.NameSpec{
		{Name: names[0], SvcID: 2001},
		{Name: names[1], SvcID: 2002},
		{Name: names[2], SvcID: 2003},
	}
	reconnCtx, reconCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer reconCancel()
	newSess, bindings, err := nodeA.Reconnect(reconnCtx, newSpecs)
	if err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if newSess.NodeID == oldSess.NodeID {
		t.Fatalf("new node id must differ from old: both %d", newSess.NodeID)
	}
	if newSess.Epoch <= oldSess.Epoch {
		t.Fatalf("epoch must advance: old %d new %d", oldSess.Epoch, newSess.Epoch)
	}
	if newSess.ConnID == oldSess.ConnID {
		t.Fatalf("connection id must differ: both %d", newSess.ConnID)
	}
	if len(bindings) != 3 {
		t.Fatalf("re-registered %d names want 3", len(bindings))
	}

	// Every name now resolves to the NEW session.
	for _, name := range names {
		b := lookupMust(t, witness, name)
		if b.NodeID != newSess.NodeID || b.Epoch != newSess.Epoch || b.ConnID != newSess.ConnID {
			t.Fatalf("name %s bound to stale session: %+v vs new %+v", name, b, newSess)
		}
	}

	// Traffic to the names reaches the NEW connection only.
	newBinding := lookupMust(t, witness, names[1])
	if err := witness.SendForward(ctx, newBinding, 2002, []byte("after-reconnect")); err != nil {
		t.Fatal(err)
	}
	msg := recA.wait(t, 2*time.Second, "after-reconnect")
	if msg.DstSvcID != 2002 {
		t.Fatalf("new-session message carried old svc id routing: DstSvcID=%d", msg.DstSvcID)
	}

	// Residual message addressed with the OLD node id + OLD epoch must be
	// rejected by the master and must never reach the new connection.
	beforeRej := witness.RejectedForwardCount()
	if err := witness.SendForwardTo(oldSess.NodeID, oldSess.Epoch, 1, []byte("STALE-OLD-EPOCH")); err != nil {
		t.Fatal(err)
	}
	waitFor(t, 2*time.Second, func() bool {
		return witness.RejectedForwardCount() > beforeRej
	}, "stale epoch forward rejected")
	// Give any erroneous delivery (if fencing were broken) a chance to appear.
	time.Sleep(150 * time.Millisecond)
	if recA.hasPayload("STALE-OLD-EPOCH") {
		t.Fatal("residual old-session message was delivered to the new connection")
	}

	// A stale close event for the old connection id after recovery is a no-op.
	res := m.Registry().CloseConnection(oldSess.ConnID)
	if res.WasCurrent {
		t.Fatal("late close of old conn must not reclaim the new session")
	}
	if m.Registry().CountNodes() != 2 { // witness + node-a(new)
		t.Fatalf("after stale close nodes=%d want 2", m.Registry().CountNodes())
	}
	if problems := m.Registry().CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency: %v", problems)
	}
}

// TestCluster_ReconnectWhileOldConnAlive exercises the adversarial ordering
// where the new registration lands before the old connection's close is
// processed (the original bug's core race), over real TCP.
func TestCluster_ReconnectWhileOldConnAlive(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()

	eventRec := newNameEventRecorder(256)
	witness := newTestNode(t, addr, "witness", nil, eventRec)

	oldRec := newForwardRecorder(64)
	oldNode := newTestNode(t, addr, "same-name", oldRec, nil)
	names := []string{"dup-0", "dup-1", "dup-2"}
	registerNames(t, oldNode, names)
	oldSess, _ := oldNode.Session()

	// New connection with the SAME node name registers while old TCP is alive.
	newRec := newForwardRecorder(64)
	newNode := newTestNode(t, addr, "same-name", newRec, nil)
	newBindings := registerNames(t, newNode, names)
	newSess, _ := newNode.Session()

	if newSess.NodeID == oldSess.NodeID {
		t.Fatal("superseding registration must allocate a fresh node id")
	}
	waitFor(t, 2*time.Second, func() bool { return m.Registry().CountNodes() == 2 }, "only witness+new session")
	snap := m.Registry().Snapshot()
	var sameNameNodes int
	for _, n := range snap.Nodes {
		if n.NodeName == "same-name" {
			sameNameNodes++
			if n.NodeID != newSess.NodeID || n.ConnID != newSess.ConnID {
				t.Fatalf("current same-name session is not the new one: %+v", n)
			}
		}
	}
	if sameNameNodes != 1 {
		t.Fatalf("same node name must have exactly one session, got %d", sameNameNodes)
	}

	// All names already point at the new session.
	for _, b := range newBindings {
		got := lookupMust(t, witness, b.Name)
		if got.ConnID != newSess.ConnID || got.Epoch != newSess.Epoch {
			t.Fatalf("name %s not on new session", b.Name)
		}
	}

	// Now close the OLD connection; its close event must be fenced.
	if err := oldNode.Close(); err != nil {
		t.Fatalf("close old node: %v", err)
	}
	time.Sleep(200 * time.Millisecond)
	if m.Registry().CountNodes() != 2 {
		t.Fatalf("new session must survive old close; nodes=%d", m.Registry().CountNodes())
	}
	if _, ok := m.Registry().SessionByConn(newSess.ConnID); !ok {
		t.Fatal("new conn session missing after old close")
	}

	// Traffic flows to the new connection.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b := lookupMust(t, witness, "dup-1")
	if err := witness.SendForward(ctx, b, 1, []byte("to-new-conn")); err != nil {
		t.Fatal(err)
	}
	newRec.wait(t, 2*time.Second, "to-new-conn")
	if oldRec.hasPayload("to-new-conn") {
		t.Fatal("message reached the old (superseded) connection")
	}

	if problems := m.Registry().CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency: %v", problems)
	}
}

// TestCluster_ConcurrentRegisterDisconnectCross runs many real TCP reconnect
// cycles for many node names concurrently while invariants are checked.
func TestCluster_ConcurrentRegisterDisconnectCross(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()

	witness := newTestNode(t, addr, "witness-cross", nil, nil)

	const namesPerNode = 5
	const nodeCount = 12
	const rounds = 16

	type nodeState struct {
		name string
		cur  *topology.ClusterNode
		rec  *forwardRecorder
	}
	states := make([]*nodeState, nodeCount)

	// Seed every node with an initial live session.
	for i := 0; i < nodeCount; i++ {
		name := fmt.Sprintf("cross-%02d", i)
		rec := newForwardRecorder(128)
		n := newTestNode(t, addr, name, rec, nil)
		registerNames(t, n, crossNames(name, namesPerNode))
		states[i] = &nodeState{name: name, cur: n, rec: rec}
	}
	waitFor(t, 3*time.Second, func() bool {
		return m.Registry().CountNames() == nodeCount*namesPerNode
	}, "all seeded names indexed")

	var wg sync.WaitGroup
	barrier := make(chan struct{})
	for i := 0; i < nodeCount; i++ {
		st := states[i]
		wg.Add(1)
		go func(idx int, st *nodeState) {
			defer wg.Done()
			<-barrier
			for r := 0; r < rounds; r++ {
				// Two concurrent actions: drop the current connection and bring
				// up a replacement registration for the same node name.
				var dropWG, regWG sync.WaitGroup
				dropWG.Add(1)
				regWG.Add(1)
				go func() {
					defer dropWG.Done()
					st.cur.SimulateNetworkDrop()
				}()
				var replacement *topology.ClusterNode
				var regErr error
				go func() {
					defer regWG.Done()
					rec := newForwardRecorder(128)
					cfg := topology.ClusterNodeConfig{
						MasterAddr: addr, NodeName: st.name, OnForward: rec.handler(),
					}
					n := topology.NewClusterNode(cfg)
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if _, err := n.ConnectAndRegister(ctx); err != nil {
						regErr = err
						return
					}
					if _, err := n.RegisterNames(ctx, crossSpecs(st.name, namesPerNode)); err != nil {
						regErr = err
						return
					}
					// Keep the recorder reachable for the final delivery check.
					st.rec = rec
					replacement = n
				}()
				dropWG.Wait()
				regWG.Wait()
				if regErr != nil {
					t.Errorf("node %s round %d re-register: %v", st.name, r, regErr)
					return
				}
				// The dropped client object is discarded; release its resources.
				old := st.cur
				st.cur = replacement
				_ = old.Close()
			}
		}(i, st)
	}
	close(barrier)
	wg.Wait()

	// Give the server a moment to process the last EOF/close events.
	waitFor(t, 2*time.Second, func() bool {
		return len(m.Registry().CheckConsistency()) == 0
	}, "registry consistent after cross")
	if problems := m.Registry().CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency after cross:\n%v", joinTestProblems(problems))
	}

	// Final convergence: exactly one session per cross node, all names bound
	// to the final client, and a forwarded message reaches each final conn.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for i, st := range states {
		sess, ok := st.cur.Session()
		if !ok {
			t.Fatalf("%s has no final session", st.name)
		}
		if got := m.Registry().CountNodes(); got > nodeCount+1 {
			t.Fatalf("too many live nodes: %d (expected %d)", got, nodeCount+1)
		}
		for _, name := range crossNames(st.name, namesPerNode) {
			b := lookupMust(t, witness, name)
			if b.NodeID != sess.NodeID || b.Epoch != sess.Epoch || b.ConnID != sess.ConnID {
				t.Fatalf("%s: name %s not on final session (bind=%+v sess=%+v)", st.name, name, b, sess)
			}
		}
		marker := fmt.Sprintf("final-%02d", i)
		b := lookupMust(t, witness, crossNames(st.name, namesPerNode)[0])
		if err := witness.SendForward(ctx, b, 1, []byte(marker)); err != nil {
			t.Fatal(err)
		}
		st.rec.wait(t, 3*time.Second, marker)
	}

	if m.Registry().CountNames() != nodeCount*namesPerNode {
		t.Fatalf("final name count=%d want %d", m.Registry().CountNames(), nodeCount*namesPerNode)
	}
}

func crossNames(node string, n int) []string {
	out := make([]string, n)
	for i := 0; i < n; i++ {
		out[i] = fmt.Sprintf("%s-svc-%d", node, i)
	}
	return out
}

func crossSpecs(node string, n int) []topology.NameSpec {
	names := crossNames(node, n)
	specs := make([]topology.NameSpec, n)
	for i, name := range names {
		specs[i] = topology.NameSpec{Name: name, SvcID: uint64(5000 + i)}
	}
	return specs
}

func joinTestProblems(ps []string) string {
	out := ""
	for _, p := range ps {
		out += "  - " + p + "\n"
	}
	return out
}

// rawConn is a plain TCP peer used to model a node that ignores Exit frames.
func rawDial(t *testing.T, addr string) net.Conn {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("raw dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestCluster_ShutdownOrderedAndNoLeaks(t *testing.T) {
	m := topology.NewClusterMaster("127.0.0.1:0")
	var phaseMu sync.Mutex
	var phases []string
	m.OnEvent = func(ev topology.ClusterEvent) {
		if ev.Kind == topology.EventShutdownPhase {
			phaseMu.Lock()
			phases = append(phases, ev.Detail)
			phaseMu.Unlock()
		}
	}
	if err := m.Start(); err != nil {
		t.Fatal(err)
	}
	addr := m.Addr()

	const nodes = 12
	var clients []*topology.ClusterNode
	rec := newForwardRecorder(64)
	for i := 0; i < nodes; i++ {
		n := newTestNode(t, addr, fmt.Sprintf("shut-%02d", i), rec, nil)
		registerNames(t, n, []string{fmt.Sprintf("shut-svc-%02d", i)})
		clients = append(clients, n)
	}
	// Two unruly raw peers that never speak protocol and ignore Exit.
	raw1 := rawDial(t, addr)
	raw2 := rawDial(t, addr)
	_ = raw1
	_ = raw2

	waitFor(t, 2*time.Second, func() bool { return m.ActiveConns() == nodes+2 }, "all conns tracked")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	report, err := m.Shutdown(ctx)
	cancel()
	if err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if report.Total > 5*time.Second {
		t.Fatalf("shutdown took %v > 5s budget", report.Total)
	}
	t.Logf("shutdown report: drain=%v notify=%v listener=%v total=%v notified=%d left=%d",
		report.Phase1Drain, report.Phase2Notify, report.Phase3Listener, report.Total,
		report.NotifiedConns, report.ActiveConnsLeft)

	if report.NotifiedConns < nodes+2 {
		t.Fatalf("notified %d conns want >= %d", report.NotifiedConns, nodes+2)
	}
	if report.ActiveConnsLeft != 0 {
		t.Fatalf("active conns left after shutdown: %d", report.ActiveConnsLeft)
	}
	if m.ActiveConns() != 0 {
		t.Fatalf("master still tracks %d conns", m.ActiveConns())
	}

	// Listener must be closed: new dial fails.
	if c, err := net.DialTimeout("tcp", addr, time.Second); err == nil {
		_ = c.Close()
		t.Fatal("listener still accepts connections after Shutdown")
	}

	// Phase ordering: drain (stop registrations) -> exit notify -> listener close.
	phaseMu.Lock()
	got := append([]string(nil), phases...)
	phaseMu.Unlock()
	if len(got) < 3 {
		t.Fatalf("expected 3 shutdown phase events, got %v", got)
	}
	if report.DrainAt.After(report.ExitNotifiedAt) || report.ExitNotifiedAt.After(report.ListenerClosedAt) {
		t.Fatalf("phase timestamps out of order: drain=%v exit=%v listener=%v",
			report.DrainAt, report.ExitNotifiedAt, report.ListenerClosedAt)
	}

	// Well-behaved clients observed Exit and disconnected.
	waitFor(t, 2*time.Second, func() bool {
		for _, n := range clients {
			if n.IsConnected() {
				return false
			}
		}
		return true
	}, "all clients disconnected after Exit")
	for _, n := range clients {
		_ = n.Close() // idempotent cleanup
	}
}

func TestCluster_RegistrationRejectedWhileDraining(t *testing.T) {
	m := startTestMaster(t)
	addr := m.Addr()
	m.BeginDrain()

	cfg := topology.ClusterNodeConfig{MasterAddr: addr, NodeName: "late-node"}
	n := topology.NewClusterNode(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := n.ConnectAndRegister(ctx)
	if err == nil {
		_ = n.Close()
		t.Fatal("registration during drain must be rejected")
	}
	t.Logf("drain registration rejected as expected: %v", err)

	sdCtx, sdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sdCancel()
	report, err := m.Shutdown(sdCtx)
	if err != nil {
		t.Fatalf("shutdown after drain: %v", err)
	}
	if report.ActiveConnsLeft != 0 || m.ActiveConns() != 0 {
		t.Fatalf("conns leaked: report=%d map=%d", report.ActiveConnsLeft, m.ActiveConns())
	}
}
