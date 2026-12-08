// Command lotou-cluster is a repeatable local multi-node sample and operational
// tool for the lotou topology consistency layer.
//
// Subcommands:
//
//	demo   Run an in-process local cluster over real loopback TCP: normal
//	       registration, name lookup, message forwarding, abrupt disconnect
//	       reclamation, reconnect recovery with fresh ids/epochs, stale-message
//	       fencing and the ordered master shutdown. Exits non-zero on any
//	       failed assertion. This is the recommended repeatable sample:
//	           go run ./cmd/lotou-cluster demo
//	           go run ./cmd/lotou-cluster demo --nodes 6 --names 10
//
//	bench  Build a 200-node x 50-name cluster and report query P50/P95/P99 and
//	       disconnect reclamation latency against the SLA (P95<=20ms,
//	       P99<=50ms, reclaim<=1s):
//	           go run ./cmd/lotou-cluster bench
//
//	master Run a standalone cluster master process with ordered graceful
//	       shutdown on Ctrl-C / SIGTERM:
//	           go run ./cmd/lotou-cluster master --addr 127.0.0.1:19100
//
//	node   Run a standalone slave node with N global services, an echo-style
//	       forward handler and automatic reconnect + re-registration:
//	           go run ./cmd/lotou-cluster node --master 127.0.0.1:19100 \
//	               --name node-1 --names 5
package main

import (
	"context"
	"flag"
	"fmt"
	"math/rand"
	"net"
	"os"
	"os/signal"
	"sort"
	"sync"
	"syscall"
	"time"

	"github.com/sydnash/lotou/topology"
)

// cliLogger adapts the sample's stdout logger to topology.Logger.
type cliLogger struct {
	prefix string
}

func (l cliLogger) Printf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stdout, "%s [%s] %s\n",
		time.Now().Format("15:04:05.000"), l.prefix, fmt.Sprintf(format, args...))
}

func infof(format string, args ...interface{}) {
	cliLogger{prefix: "lotou-cluster"}.Printf(format, args...)
}

func failf(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "FAILED: "+format+"\n", args...)
	os.Exit(1)
}

// deliveryRecorder collects forwarded messages for assertions.
type deliveryRecorder struct {
	mu     sync.Mutex
	msgs   []*topology.ForwardMessage
	signal chan *topology.ForwardMessage
}

func newDeliveryRecorder(buf int) *deliveryRecorder {
	return &deliveryRecorder{signal: make(chan *topology.ForwardMessage, buf)}
}

func (r *deliveryRecorder) handler() func(*topology.ForwardMessage) {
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

func (r *deliveryRecorder) waitPayload(timeout time.Duration, want string) *topology.ForwardMessage {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case m := <-r.signal:
			if string(m.Payload) == want {
				return m
			}
		case <-deadline.C:
			r.mu.Lock()
			defer r.mu.Unlock()
			failf("timed out waiting for payload %q (got %d messages)", want, len(r.msgs))
			return nil
		}
	}
}

func (r *deliveryRecorder) hasPayload(want string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range r.msgs {
		if string(m.Payload) == want {
			return true
		}
	}
	return false
}

func (r *deliveryRecorder) drain() {
	for {
		select {
		case <-r.signal:
		default:
			return
		}
	}
}

type nameEventRecorder struct {
	ch chan topology.NameEvent
}

func newNameEventRecorder(buf int) *nameEventRecorder {
	return &nameEventRecorder{ch: make(chan topology.NameEvent, buf)}
}

func (r *nameEventRecorder) handler() func(topology.NameEvent) {
	return func(ev topology.NameEvent) {
		select {
		case r.ch <- ev:
		default:
		}
	}
}

func nodeName(i int) string   { return fmt.Sprintf("node-%02d", i) }
func svcName(i, j int) string { return fmt.Sprintf("%s-svc-%02d", nodeName(i), j) }

func specsForNode(i, n int, svcBase uint64) []topology.NameSpec {
	specs := make([]topology.NameSpec, n)
	for j := 0; j < n; j++ {
		specs[j] = topology.NameSpec{Name: svcName(i, j), SvcID: svcBase + uint64(j)}
	}
	return specs
}

func waitCond(timeout time.Duration, cond func() bool, msg string) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	failf("condition not met within %s: %s", timeout, msg)
}

func percentile(d []time.Duration, p float64) time.Duration {
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	idx := int(float64(len(d)) * p)
	if idx >= len(d) {
		idx = len(d) - 1
	}
	return d[idx]
}

func lookupSample(n *topology.ClusterNode, name string) topology.NameBinding {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	b, ok, err := n.LookupName(ctx, name)
	if err != nil || !ok {
		failf("sample lookup %s failed: ok=%v err=%v", name, ok, err)
	}
	return b
}

// ---------------------------------------------------------------- demo ----

func runDemo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)
	addr := fs.String("addr", "127.0.0.1:0", "master listen address (0 = ephemeral)")
	nodeCount := fs.Int("nodes", 4, "number of slave nodes")
	nameCount := fs.Int("names", 5, "global service names per node")
	queryCount := fs.Int("queries", 300, "sequential lookup latency samples")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}
	if *nodeCount < 2 || *nameCount < 1 {
		failf("--nodes must be >= 2 and --names >= 1")
	}

	fmt.Println("== lotou-cluster demo ==")
	master := topology.NewClusterMaster(*addr).WithLogger(cliLogger{prefix: "master"})
	master.OnEvent = func(ev topology.ClusterEvent) {
		if ev.Kind == topology.EventNodeReclaimed {
			infof("event: reclaimed node=%s id=%d names=%d", ev.NodeName, ev.NodeID, len(ev.Removed))
		}
	}
	if err := master.Start(); err != nil {
		failf("master start: %v", err)
	}
	realAddr := master.Addr()
	infof("master listening on %s", realAddr)

	type worker struct {
		node  *topology.ClusterNode
		rec   *deliveryRecorder
		names []string
		specs []topology.NameSpec
	}
	workers := make([]*worker, 0, *nodeCount)
	for i := 0; i < *nodeCount; i++ {
		rec := newDeliveryRecorder(256)
		n := topology.NewClusterNode(topology.ClusterNodeConfig{
			MasterAddr: realAddr, NodeName: nodeName(i),
			OnForward: rec.handler(), Logger: cliLogger{prefix: nodeName(i)},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		info, err := n.ConnectAndRegister(ctx)
		if err == nil {
			specs := specsForNode(i, *nameCount, 1000+uint64(i*100))
			_, err = n.RegisterNames(ctx, specs)
			if err == nil {
				names := make([]string, *nameCount)
				for j := range names {
					names[j] = svcName(i, j)
				}
				workers = append(workers, &worker{node: n, rec: rec, names: names, specs: specs})
				infof("registered %s nodeID=%d epoch=%d connID=%d names=%d",
					nodeName(i), info.NodeID, info.Epoch, info.ConnID, *nameCount)
			}
		}
		cancel()
		if err != nil {
			failf("worker %s registration: %v", nodeName(i), err)
		}
	}

	nameEvents := newNameEventRecorder(512)
	controller := topology.NewClusterNode(topology.ClusterNodeConfig{
		MasterAddr: realAddr, NodeName: "controller",
		OnNameEvent: nameEvents.handler(), Logger: cliLogger{prefix: "controller"},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if _, err := controller.ConnectAndRegister(ctx); err != nil {
		cancel()
		failf("controller register: %v", err)
	}
	cancel()

	wantNames := *nodeCount * *nameCount
	waitCond(5*time.Second, func() bool { return master.Registry().CountNames() == wantNames },
		fmt.Sprintf("index %d names", wantNames))
	if problems := master.Registry().CheckConsistency(); len(problems) != 0 {
		failf("registry inconsistency after registration: %v", problems)
	}
	fmt.Printf("[1/6] normal registration OK: %d nodes, %d global names\n", *nodeCount, wantNames)

	// Lookup latency samples.
	lat := make([]time.Duration, 0, *queryCount)
	for q := 0; q < *queryCount; q++ {
		name := svcName(q%*nodeCount, q%*nameCount)
		t0 := time.Now()
		lctx, lcancel := context.WithTimeout(context.Background(), 5*time.Second)
		b, ok, err := controller.LookupName(lctx, name)
		lcancel()
		if err != nil || !ok {
			failf("lookup %s: ok=%v err=%v", name, ok, err)
		}
		if b.NodeName != nodeName(q%*nodeCount) {
			failf("lookup %s resolved to %s", name, b.NodeName)
		}
		lat = append(lat, time.Since(t0))
	}
	fmt.Printf("[2/6] lookup OK: %d queries p50=%v p95=%v p99=%v (SLA p95<=20ms p99<=50ms)\n",
		*queryCount, percentile(lat, .50), percentile(lat, .95), percentile(lat, .99))

	// Forward delivery to worker 0.
	target := workers[0]
	b0 := lookupSample(controller, target.names[0])
	fctx, fcancel := context.WithTimeout(context.Background(), 5*time.Second)
	if err := controller.SendForward(fctx, b0, target.specs[0].SvcID, []byte("demo-ping")); err != nil {
		fcancel()
		failf("forward: %v", err)
	}
	fcancel()
	msg := target.rec.waitPayload(3*time.Second, "demo-ping")
	if msg.DstSvcID != target.specs[0].SvcID {
		failf("forward dst svc id mismatch: %d", msg.DstSvcID)
	}
	fmt.Printf("[3/6] forward OK: controller -> %s/%s delivered (src=%s)\n",
		nodeName(0), target.names[0], msg.SrcNodeName)

	// Disconnect worker 1 abruptly and verify immediate full reclamation.
	victim := workers[1]
	oldSess, _ := victim.node.Session()
	oldBinding := lookupSample(controller, victim.names[*nameCount/2])
	_ = oldBinding
	reclaimStart := time.Now()
	victim.node.SimulateNetworkDrop()
	expectedNodes := *nodeCount // N workers + controller minus 1 victim = N
	waitCond(time.Second, func() bool {
		for _, n := range victim.names {
			if _, ok := master.Registry().LookupName(n); ok {
				return false
			}
		}
		return master.Registry().CountNodes() == expectedNodes
	}, "victim names reclaimed")
	reclaimElapsed := time.Since(reclaimStart)
	if reclaimElapsed > time.Second {
		failf("reclaim took %v > 1s", reclaimElapsed)
	}
	fmt.Printf("[4/6] disconnect reclaim OK: %d names of %s reclaimed in %v (limit 1s)\n",
		*nameCount, nodeName(1), reclaimElapsed)

	// Controller must observe the NameDeleted broadcast batch.
	deadline := time.After(2 * time.Second)
	var deletedCount int
	for deletedCount < *nameCount {
		select {
		case ev := <-nameEvents.ch:
			if !ev.Added {
				deletedCount += len(ev.Bindings)
			}
		case <-deadline:
			failf("controller observed only %d deletions, want %d", deletedCount, *nameCount)
		}
	}
	for _, n := range victim.names {
		if _, ok, _ := controller.LookupName(context.Background(), n); ok {
			failf("name %s still queryable after disconnect", n)
		}
	}

	// Reconnect the same node name with a fresh connection and re-register.
	victim.rec.drain()
	newSpecs := specsForNode(1, *nameCount, 20000)
	rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
	newSess, bindings, err := victim.node.Reconnect(rctx, newSpecs)
	rcancel()
	if err != nil {
		failf("reconnect: %v", err)
	}
	if newSess.NodeID == oldSess.NodeID || newSess.Epoch <= oldSess.Epoch || newSess.ConnID == oldSess.ConnID {
		failf("reconnect session did not get fresh identity: old=%+v new=%+v", oldSess, newSess)
	}
	if len(bindings) != *nameCount {
		failf("re-registered %d names want %d", len(bindings), *nameCount)
	}
	for _, n := range victim.names {
		b := lookupSample(controller, n)
		if b.NodeID != newSess.NodeID || b.Epoch != newSess.Epoch || b.ConnID != newSess.ConnID {
			failf("name %s bound to stale session after reconnect: %+v", n, b)
		}
	}
	fmt.Printf("[5/6] reconnect OK: %s old nodeID=%d/epoch=%d -> new nodeID=%d/epoch=%d; names rebound\n",
		nodeName(1), oldSess.NodeID, oldSess.Epoch, newSess.NodeID, newSess.Epoch)

	newBinding := lookupSample(controller, victim.names[*nameCount/2])
	fctx, fcancel = context.WithTimeout(context.Background(), 5*time.Second)
	if err := controller.SendForward(fctx, newBinding, newSpecs[*nameCount/2].SvcID, []byte("demo-after-reconnect")); err != nil {
		fcancel()
		failf("post-reconnect forward: %v", err)
	}
	fcancel()
	rep := victim.rec.waitPayload(3*time.Second, "demo-after-reconnect")
	if rep.DstSvcID != newSpecs[*nameCount/2].SvcID {
		failf("post-reconnect message routed with stale svc id %d", rep.DstSvcID)
	}

	// Residual message addressed with the OLD node id/epoch is fenced.
	beforeRej := controller.RejectedForwardCount()
	if err := controller.SendForwardTo(oldSess.NodeID, oldSess.Epoch, 1, []byte("STALE-RESIDUAL")); err != nil {
		failf("stale forward write: %v", err)
	}
	waitCond(2*time.Second, func() bool { return controller.RejectedForwardCount() > beforeRej },
		"stale old-session forward rejected")
	time.Sleep(150 * time.Millisecond)
	if victim.rec.hasPayload("STALE-RESIDUAL") {
		failf("stale residual message was delivered to the new connection")
	}
	// A late close for the old connection id must be a no-op.
	if res := master.Registry().CloseConnection(oldSess.ConnID); res.WasCurrent {
		failf("late close of old conn reclaimed the new session")
	}
	if problems := master.Registry().CheckConsistency(); len(problems) != 0 {
		failf("registry inconsistency after recovery: %v", problems)
	}
	fmt.Printf("[6/6] fencing OK: stale old-id/epoch message rejected; old close event ignored; new connection serves traffic\n")

	// Ordered shutdown with the 5s budget and no leaked connections.
	sdCtx, sdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	report, err := master.Shutdown(sdCtx)
	sdCancel()
	if err != nil {
		failf("master shutdown: %v", err)
	}
	if report.Total > 5*time.Second {
		failf("shutdown took %v > 5s", report.Total)
	}
	if report.ActiveConnsLeft != 0 || master.ActiveConns() != 0 {
		failf("connections leaked: report=%d map=%d", report.ActiveConnsLeft, master.ActiveConns())
	}
	for _, w := range workers {
		_ = w.node.Close()
	}
	_ = controller.Close()
	if c, derr := net.DialTimeout("tcp", realAddr, time.Second); derr == nil {
		_ = c.Close()
		failf("listener still accepting after shutdown")
	}
	fmt.Printf("shutdown OK: drain=%v notify=%v listener-close=%v total=%v notified=%d conns-left=0\n",
		report.Phase1Drain, report.Phase2Notify, report.Phase3Listener, report.Total, report.NotifiedConns)
	fmt.Println("== DEMO PASSED ==")
}

// ---------------------------------------------------------------- bench ----

func runBench(args []string) {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)
	addr := fs.String("addr", "127.0.0.1:0", "master listen address")
	nodes := fs.Int("nodes", 200, "node count")
	names := fs.Int("names", 50, "names per node")
	queries := fs.Int("queries", 4000, "lookup samples")
	workers := fs.Int("workers", 16, "concurrent query workers")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	fmt.Println("== lotou-cluster scale bench ==")
	master := topology.NewClusterMaster(*addr).WithLogger(cliLogger{prefix: "master"})
	if err := master.Start(); err != nil {
		failf("master start: %v", err)
	}
	realAddr := master.Addr()
	benchStart := time.Now()

	type bnode struct{ n *topology.ClusterNode }
	all := make([]*bnode, 0, *nodes)
	allNames := make([]string, 0, *nodes**names)
	for i := 0; i < *nodes; i++ {
		n := topology.NewClusterNode(topology.ClusterNodeConfig{
			MasterAddr: realAddr, NodeName: nodeName(i), Logger: cliLogger{prefix: nodeName(i)},
		})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, err := n.ConnectAndRegister(ctx); err != nil {
			cancel()
			failf("node %d register: %v", i, err)
		}
		specs := specsForNode(i, *names, uint64(i**names+1))
		if _, err := n.RegisterNames(ctx, specs); err != nil {
			cancel()
			failf("names node %d: %v", i, err)
		}
		cancel()
		all = append(all, &bnode{n: n})
		for j := 0; j < *names; j++ {
			allNames = append(allNames, svcName(i, j))
		}
	}
	waitCond(10*time.Second, func() bool { return master.Registry().CountNames() == *nodes**names }, "names indexed")
	fmt.Printf("setup: %d nodes x %d names = %d names in %v\n", *nodes, *names, *nodes**names, time.Since(benchStart))

	witness := topology.NewClusterNode(topology.ClusterNodeConfig{
		MasterAddr: realAddr, NodeName: "bench-witness", Logger: cliLogger{prefix: "witness"},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	if _, err := witness.ConnectAndRegister(ctx); err != nil {
		cancel()
		failf("witness: %v", err)
	}
	cancel()

	for i := 0; i < 200; i++ {
		lctx, lc := context.WithTimeout(context.Background(), 5*time.Second)
		if _, _, err := witness.LookupName(lctx, allNames[i%len(allNames)]); err != nil {
			lc()
			failf("warmup: %v", err)
		}
		lc()
	}

	per := *queries / *workers
	lat := make([]time.Duration, 0, *workers*per)
	var mu sync.Mutex
	var wg sync.WaitGroup
	qStart := time.Now()
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func(seed int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(seed + 7)))
			local := make([]time.Duration, 0, per)
			for k := 0; k < per; k++ {
				name := allNames[rng.Intn(len(allNames))]
				t0 := time.Now()
				lctx, lc := context.WithTimeout(context.Background(), 5*time.Second)
				_, ok, err := witness.LookupName(lctx, name)
				lc()
				if err != nil || !ok {
					failf("bench lookup %s: ok=%v err=%v", name, ok, err)
				}
				local = append(local, time.Since(t0))
			}
			mu.Lock()
			lat = append(lat, local...)
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	qWall := time.Since(qStart)
	p95 := percentile(lat, .95)
	p99 := percentile(lat, .99)
	fmt.Printf("query: n=%d workers=%d wall=%v qps=%.0f p50=%v p95=%v (SLA 20ms) p99=%v (SLA 50ms)\n",
		len(lat), *workers, qWall, float64(len(lat))/qWall.Seconds(), percentile(lat, .5), p95, p99)
	if p95 > 20*time.Millisecond || p99 > 50*time.Millisecond {
		failf("query SLA missed: p95=%v p99=%v", p95, p99)
	}

	victim := all[0].n
	victimNames := make([]string, *names)
	for j := 0; j < *names; j++ {
		victimNames[j] = svcName(0, j)
	}
	rStart := time.Now()
	victim.SimulateNetworkDrop()
	waitCond(time.Second, func() bool {
		for _, n := range victimNames {
			if _, ok := master.Registry().LookupName(n); ok {
				return false
			}
		}
		return true
	}, "bench reclaim")
	rElapsed := time.Since(rStart)
	fmt.Printf("reclaim: %d names in %v (SLA 1s)\n", *names, rElapsed)
	if rElapsed > time.Second {
		failf("reclaim SLA missed: %v", rElapsed)
	}

	sdCtx, sdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	report, err := master.Shutdown(sdCtx)
	sdCancel()
	if err != nil {
		failf("shutdown: %v", err)
	}
	for _, b := range all {
		_ = b.n.Close()
	}
	_ = witness.Close()
	fmt.Printf("shutdown total=%v conns-left=%d\n", report.Total, report.ActiveConnsLeft)
	fmt.Println("== BENCH PASSED: all SLAs met ==")
}

// ---------------------------------------------------------------- master ---

func runMaster(args []string) {
	fs := flag.NewFlagSet("master", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)
	addr := fs.String("addr", "127.0.0.1:19100", "listen address")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	m := topology.NewClusterMaster(*addr).WithLogger(cliLogger{prefix: "master"})
	if err := m.Start(); err != nil {
		failf("master start: %v", err)
	}
	infof("cluster master listening on %s (Ctrl-C to shut down ordered)", m.Addr())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	<-ctx.Done()
	infof("shutdown signal received; phase 1 stop registrations -> phase 2 notify nodes -> phase 3 close listener")
	sdCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	report, err := m.Shutdown(sdCtx)
	if err != nil {
		infof("shutdown error: %v (report=%+v)", err, report)
		os.Exit(1)
	}
	infof("master stopped cleanly: total=%v notified=%d conns-left=%d",
		report.Total, report.NotifiedConns, report.ActiveConnsLeft)
}

// ---------------------------------------------------------------- node -----

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ContinueOnError)
	fs.SetOutput(os.Stdout)
	masterAddr := fs.String("master", "127.0.0.1:19100", "master address")
	name := fs.String("name", "node-1", "unique node name")
	nameCount := fs.Int("names", 5, "global service names")
	heartbeat := fs.Duration("heartbeat", 2*time.Second, "heartbeat interval (0 disables)")
	if err := fs.Parse(args); err != nil {
		os.Exit(2)
	}

	var n *topology.ClusterNode
	specs := specsForNode(indexFromName(*name), *nameCount, 10000)
	cfg := topology.ClusterNodeConfig{
		MasterAddr: *masterAddr, NodeName: *name,
		HeartbeatInterval: *heartbeat,
		Logger:            cliLogger{prefix: *name},
		OnForward: func(m *topology.ForwardMessage) {
			infof("node %s recv forward from %s#%d epoch=%d svc=%d payload=%q",
				*name, m.SrcNodeName, m.SrcNodeID, m.SrcEpoch, m.DstSvcID, string(m.Payload))
			if len(m.Payload) >= 5 && string(m.Payload[:5]) == "ping:" {
				reply := append([]byte("pong:"), m.Payload[5:]...)
				if err := n.SendForwardTo(m.SrcNodeID, m.SrcEpoch, m.SrcSvcID, reply); err != nil {
					infof("reply forward failed: %v", err)
				}
			}
		},
		OnMasterExit: func() { infof("node %s received master Exit", *name) },
	}
	n = topology.NewClusterNode(cfg)

	stopped := make(chan struct{})
	go func() {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		<-ctx.Done()
		close(stopped)
		_ = n.Close()
	}()

	// Initial registration with retry (master may still be starting).
	for {
		select {
		case <-stopped:
			return
		default:
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		info, err := n.ConnectAndRegister(ctx)
		if err == nil {
			_, err = n.RegisterNames(ctx, specs)
		}
		cancel()
		if err == nil {
			infof("node %s registered: nodeID=%d epoch=%d connID=%d names=%d",
				*name, info.NodeID, info.Epoch, info.ConnID, *nameCount)
			break
		}
		infof("registration failed: %v; retry in 2s", err)
		select {
		case <-stopped:
			return
		case <-time.After(2 * time.Second):
		}
	}

	// Supervisor: detect drops and reconnect + re-register automatically.
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stopped:
			infof("node %s exiting", *name)
			return
		case <-ticker.C:
			if n.IsConnected() {
				continue
			}
			infof("node %s connection down; reconnecting and re-registering", *name)
			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			info, bindings, err := n.Reconnect(rctx, specs)
			rcancel()
			if err != nil {
				infof("reconnect failed: %v; retry", err)
				time.Sleep(2 * time.Second)
				continue
			}
			infof("node %s reconnected: new nodeID=%d epoch=%d connID=%d names=%d (old session fenced)",
				*name, info.NodeID, info.Epoch, info.ConnID, len(bindings))
		}
	}
}

func indexFromName(name string) int {
	var i int
	if _, err := fmt.Sscanf(name, "node-%d", &i); err == nil {
		return i
	}
	return 0
}

func main() {
	if len(os.Args) < 2 {
		runDemo(nil)
		return
	}
	switch os.Args[1] {
	case "demo":
		runDemo(os.Args[2:])
	case "bench":
		runBench(os.Args[2:])
	case "master":
		runMaster(os.Args[2:])
	case "node":
		runNode(os.Args[2:])
	case "-h", "--help", "help":
		fmt.Println("usage: lotou-cluster <demo|bench|master|node> [flags]; pass -h to a subcommand for its flags")
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n", os.Args[1])
		os.Exit(2)
	}
}
