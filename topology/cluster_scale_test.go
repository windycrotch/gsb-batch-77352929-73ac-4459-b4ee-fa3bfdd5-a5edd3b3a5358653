package topology_test

import (
	"context"
	"fmt"
	"math/rand"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/sydnash/lotou/topology"
)

const (
	scaleNodeCount      = 200
	scaleNamesPerNode   = 50
	scaleQueryWorkers   = 16
	scaleQueriesPerWork = 250 // 4000 queries total
	scaleQueryTimeout   = 5 * time.Second
)

func scaleNodeName(i int) string { return fmt.Sprintf("node-%03d", i) }
func scaleServiceName(i, j int) string {
	return fmt.Sprintf("%s-svc-%02d", scaleNodeName(i), j)
}

type scaleEnv struct {
	m         *topology.ClusterMaster
	addr      string
	nodes     []*topology.ClusterNode
	witnesses []*topology.ClusterNode
	names     []string
	node0     *topology.ClusterNode
	events    chan topology.ClusterEvent
}

// setupScaleCluster builds the full 200-node x 50-name topology over real
// loopback TCP connections. It works for both tests and benchmarks.
func setupScaleCluster(tb testing.TB, nodeCount, namesPerNode, witnessCount int) *scaleEnv {
	tb.Helper()
	m := topology.NewClusterMaster("127.0.0.1:0")
	evCh := make(chan topology.ClusterEvent, 4096)
	m.OnEvent = func(ev topology.ClusterEvent) {
		select {
		case evCh <- ev:
		default: // never block the state machine on observers
		}
	}
	if err := m.Start(); err != nil {
		tb.Fatalf("scale master start: %v", err)
	}
	tb.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, _ = m.Shutdown(ctx)
	})

	env := &scaleEnv{m: m, addr: m.Addr(), events: evCh}

	for q := 0; q < witnessCount; q++ {
		w := topology.NewClusterNode(topology.ClusterNodeConfig{
			MasterAddr: m.Addr(), NodeName: fmt.Sprintf("witness-%02d", q),
		})
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		if _, err := w.ConnectAndRegister(ctx); err != nil {
			cancel()
			tb.Fatalf("witness %d register: %v", q, err)
		}
		cancel()
		env.witnesses = append(env.witnesses, w)
		tb.Cleanup(func() { _ = w.Close() })
	}

	setupStart := time.Now()
	for i := 0; i < nodeCount; i++ {
		nodeName := scaleNodeName(i)
		n := topology.NewClusterNode(topology.ClusterNodeConfig{
			MasterAddr: m.Addr(), NodeName: nodeName,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		if _, err := n.ConnectAndRegister(ctx); err != nil {
			cancel()
			tb.Fatalf("scale node %s register: %v", nodeName, err)
		}
		specs := make([]topology.NameSpec, namesPerNode)
		for j := 0; j < namesPerNode; j++ {
			nname := scaleServiceName(i, j)
			specs[j] = topology.NameSpec{Name: nname, SvcID: uint64(i*namesPerNode + j + 1)}
			env.names = append(env.names, nname)
		}
		if _, err := n.RegisterNames(ctx, specs); err != nil {
			cancel()
			tb.Fatalf("scale node %s register names: %v", nodeName, err)
		}
		cancel()
		env.nodes = append(env.nodes, n)
		tb.Cleanup(func() { _ = n.Close() })
		if i == 0 {
			env.node0 = n
		}
	}

	wantNames := nodeCount * namesPerNode
	waitFor(tb, 10*time.Second, func() bool { return m.Registry().CountNames() == wantNames },
		fmt.Sprintf("scale %d names indexed", wantNames))
	tb.Logf("scale setup: %d nodes x %d names = %d names in %v",
		nodeCount, namesPerNode, wantNames, time.Since(setupStart))
	return env
}

// percentile returns the nearest-rank percentile of sorted durations.
func percentile(sorted []time.Duration, p float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)) * p)
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func drainClusterEvents(ch chan topology.ClusterEvent) {
	for {
		select {
		case <-ch:
		default:
			return
		}
	}
}

// TestScale_200Nodes_50Names verifies the stated performance SLA on a real
// local multi-node topology:
//   - single name lookup P95 <= 20ms and P99 <= 50ms under concurrency;
//   - all 50 names of a disconnected node are reclaimed within 1s.
func TestScale_200Nodes_50Names_QueryAndReclaimSLA(t *testing.T) {
	env := setupScaleCluster(t, scaleNodeCount, scaleNamesPerNode, 8)
	reg := env.m.Registry()
	if reg.CountNames() != scaleNodeCount*scaleNamesPerNode {
		t.Fatalf("name count=%d want %d", reg.CountNames(), scaleNodeCount*scaleNamesPerNode)
	}

	ctx := context.Background()
	// Warm up (JIT, maps, connections).
	for i := 0; i < 200; i++ {
		if _, _, err := env.witnesses[i%len(env.witnesses)].LookupName(ctx, env.names[i]); err != nil {
			t.Fatalf("warmup lookup: %v", err)
		}
	}

	// Concurrent query load across the witness connections.
	latencies := make([]time.Duration, 0, scaleQueryWorkers*scaleQueriesPerWork)
	var latMu sync.Mutex
	var wg sync.WaitGroup
	queryStart := time.Now()
	for w := 0; w < scaleQueryWorkers; w++ {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			client := env.witnesses[worker%len(env.witnesses)]
			rng := rand.New(rand.NewSource(int64(1000 + worker)))
			local := make([]time.Duration, 0, scaleQueriesPerWork)
			for k := 0; k < scaleQueriesPerWork; k++ {
				name := env.names[rng.Intn(len(env.names))]
				t0 := time.Now()
				b, ok, err := client.LookupName(ctx, name)
				d := time.Since(t0)
				if err != nil {
					t.Errorf("worker %d lookup %s error: %v", worker, name, err)
					continue
				}
				if !ok {
					t.Errorf("worker %d lookup %s returned not found", worker, name)
					continue
				}
				if b.Name != name {
					t.Errorf("lookup returned wrong name %q for %q", b.Name, name)
				}
				local = append(local, d)
			}
			latMu.Lock()
			latencies = append(latencies, local...)
			latMu.Unlock()
		}(w)
	}
	wg.Wait()
	queryWall := time.Since(queryStart)

	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	p50 := percentile(latencies, 0.50)
	p95 := percentile(latencies, 0.95)
	p99 := percentile(latencies, 0.99)
	t.Logf("QUERY: n=%d workers=%d wall=%v qps=%.0f p50=%v p95=%v (limit 20ms) p99=%v (limit 50ms)",
		len(latencies), scaleQueryWorkers, queryWall,
		float64(len(latencies))/queryWall.Seconds(), p50, p95, p99)

	if p95 > 20*time.Millisecond {
		t.Fatalf("P95 lookup latency %v exceeds 20ms SLA", p95)
	}
	if p99 > 50*time.Millisecond {
		t.Fatalf("P99 lookup latency %v exceeds 50ms SLA", p99)
	}

	// Disconnect node-000 (50 global names) and measure full reclamation.
	node0Names := make([]string, scaleNamesPerNode)
	for j := 0; j < scaleNamesPerNode; j++ {
		node0Names[j] = scaleServiceName(0, j)
	}
	// Drain stale events so the reclaim event is easy to spot.
	drainClusterEvents(env.events)

	reclaimStart := time.Now()
	env.node0.SimulateNetworkDrop()

	waitFor(t, time.Second, func() bool {
		for _, name := range node0Names {
			if _, ok := reg.LookupName(name); ok {
				return false
			}
		}
		// 200 nodes + 8 witnesses; node-000 is gone.
		return reg.CountNodes() == scaleNodeCount+len(env.witnesses)-1
	}, "all 50 node-000 names reclaimed within 1s")
	reclaimElapsed := time.Since(reclaimStart)
	t.Logf("RECLAIM: node-%03d %d names reclaimed in %v (limit 1s)", 0, scaleNamesPerNode, reclaimElapsed)
	if reclaimElapsed > time.Second {
		t.Fatalf("reclaim latency %v exceeds 1s SLA", reclaimElapsed)
	}

	// The server-side reclamation event must be emitted with the full name set.
	eventDeadline := time.After(2 * time.Second)
	var reclaimEv topology.ClusterEvent
	for reclaimEv.Kind != topology.EventNodeReclaimed {
		select {
		case ev := <-env.events:
			reclaimEv = ev
		case <-eventDeadline:
			t.Fatal("did not receive node_reclaimed event")
		}
	}
	if reclaimEv.NodeName != scaleNodeName(0) || len(reclaimEv.Removed) != scaleNamesPerNode {
		t.Fatalf("reclaim event mismatch: %+v", reclaimEv)
	}

	// The reclaimed names must stay gone and the registry stays consistent.
	time.Sleep(100 * time.Millisecond)
	for _, name := range node0Names {
		if _, ok := reg.LookupName(name); ok {
			t.Fatalf("name %s reappeared after reclaim", name)
		}
	}
	if problems := reg.CheckConsistency(); len(problems) != 0 {
		t.Fatalf("consistency after scale reclaim: %v", problems)
	}
}

// BenchmarkRegistryLookup_10k measures the pure in-memory name index cost.
func BenchmarkRegistryLookup_10kNames(b *testing.B) {
	r := topology.NewClusterRegistry()
	names := make([]string, 0, scaleNodeCount*scaleNamesPerNode)
	for i := 0; i < scaleNodeCount; i++ {
		info, _, err := r.RegisterNode(scaleNodeName(i), uint64(i+1), "")
		if err != nil {
			b.Fatal(err)
		}
		specs := make([]topology.NameSpec, scaleNamesPerNode)
		for j := 0; j < scaleNamesPerNode; j++ {
			name := scaleServiceName(i, j)
			specs[j] = topology.NameSpec{Name: name}
			names = append(names, name)
		}
		if _, _, err := r.RegisterNames(info.NodeName, info.ConnID, specs); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for k := 0; k < b.N; k++ {
		_, _ = r.LookupName(names[k%len(names)])
	}
}

// BenchmarkClusterLookupRPC_200x50 measures the end-to-end lookup RPC over
// TCP+JSON at the full scale.
func BenchmarkClusterLookupRPC_200x50(b *testing.B) {
	env := setupScaleCluster(b, scaleNodeCount, scaleNamesPerNode, 1)
	client := env.witnesses[0]
	ctx := context.Background()
	if _, _, err := client.LookupName(ctx, env.names[0]); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for k := 0; k < b.N; k++ {
		name := env.names[k%len(env.names)]
		if _, _, err := client.LookupName(ctx, name); err != nil {
			b.Fatal(err)
		}
	}
}
