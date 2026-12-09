// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// leastLoadedPlan is the same preference order the controller uses: surviving
// nodes sorted by accounted usage ascending, ties by node name.
func leastLoadedPlan(_ context.Context, _ logr.Logger, _ *v1alpha1.Instance, nodes []*ContainerInfo) ([]*ContainerInfo, error) {
	ordered := make([]*ContainerInfo, len(nodes))
	copy(ordered, nodes)
	sort.SliceStable(ordered, func(i, j int) bool {
		if ordered[i].NumInstances() != ordered[j].NumInstances() {
			return ordered[i].NumInstances() < ordered[j].NumInstances()
		}
		return ordered[i].Node().Name < ordered[j].Node().Name
	})
	return ordered, nil
}

func newTestCache(t *testing.T, defaultCapacity int) *Cache {
	t.Helper()
	c := NewCache(logr.Discard(), DefaultCacheStrategy)
	c.SetDefaultCapacity(defaultCapacity)
	c.SetRetryDelays(time.Millisecond, 10*time.Millisecond)
	return c
}

func testNode(name string, annotationCapacity string) *v1alpha1.Node {
	n := &v1alpha1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("node-uid-" + name)},
	}
	if annotationCapacity != "" {
		n.Annotations = map[string]string{CapacityAnnotation: annotationCapacity}
	}
	return n
}

func testInstance(namespace, name, uid string) *v1alpha1.Instance {
	return &v1alpha1.Instance{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
			UID:       types.UID(uid),
		},
	}
}

func scheduleAndConfirm(t *testing.T, c *Cache, inst *v1alpha1.Instance) *Decision {
	t.Helper()
	dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
	if err != nil {
		t.Fatalf("Schedule(%s/%s) unexpected error: %v", inst.Namespace, inst.Name, err)
	}
	c.Confirm(dec, nil)
	return dec
}

func TestCapacityEnforcedByAnnotationAndDefault(t *testing.T) {
	c := newTestCache(t, 0) // unlimited default
	c.AddContainer(testNode("n-anno", "2"))
	c.AddContainer(testNode("n-default", ""))

	// Annotation capacity 2 on n-anno; default unlimited on n-default.
	// Least-loaded placement alternates by usage; force the annotated node by
	// scheduling directly against a plan that only returns it.
	annoOnly := func(_ context.Context, _ logr.Logger, _ *v1alpha1.Instance, nodes []*ContainerInfo) ([]*ContainerInfo, error) {
		var out []*ContainerInfo
		for _, n := range nodes {
			if n.Node().Name == "n-anno" {
				out = append(out, n)
			}
		}
		return out, nil
	}

	for i := 0; i < 2; i++ {
		inst := testInstance("ns", fmt.Sprintf("a%d", i), fmt.Sprintf("uid-anno-%d", i))
		dec, err := c.Schedule(context.Background(), logr.Discard(), inst, annoOnly)
		if err != nil {
			t.Fatalf("anno schedule %d: %v", i, err)
		}
		c.Confirm(dec, nil)
	}

	third := testInstance("ns", "a2", "uid-anno-2")
	_, err := c.Schedule(context.Background(), logr.Discard(), third, annoOnly)
	var nc *NoCapacityError
	if !errors.As(err, &nc) || nc.Reason != NoCapacityFull {
		t.Fatalf("expected NoCapacityFull after annotation cap, got %v", err)
	}
	if inst := third; inst.Spec.NodeRef != nil {
		t.Fatalf("failed scheduling must not mutate instance NodeRef")
	}

	committed, reserved, capacity, explicit, ok := c.NodeUsage("n-anno")
	if !ok || !explicit || capacity != 2 || committed != 2 || reserved != 0 {
		t.Fatalf("unexpected n-anno usage: committed=%d reserved=%d cap=%d explicit=%v ok=%v", committed, reserved, capacity, explicit, ok)
	}

	// Default capacity applies to unannotated nodes.
	c2 := newTestCache(t, 1)
	c2.AddContainer(testNode("d1", ""))
	scheduleAndConfirm(t, c2, testInstance("ns", "d0", "uid-d0"))
	_, err = c2.Schedule(context.Background(), logr.Discard(), testInstance("ns", "d1", "uid-d1"), leastLoadedPlan)
	if !errors.As(err, &nc) || nc.Reason != NoCapacityFull {
		t.Fatalf("expected default capacity Full, got %v", err)
	}
}

func TestRollbackReleasesLastSlot(t *testing.T) {
	c := newTestCache(t, 1)
	c.AddContainer(testNode("n1", ""))

	inst := testInstance("ns", "i1", "uid-rb-1")
	dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
	if err != nil {
		t.Fatal(err)
	}
	if got := dec.NodeName(); got != "n1" {
		t.Fatalf("decision node = %q, want n1", got)
	}
	if _, _, _, _, ok := c.NodeUsage("n1"); !ok {
		t.Fatal("node missing")
	}
	if committed, reserved, _, _, _ := c.NodeUsage("n1"); committed != 0 || reserved != 1 {
		t.Fatalf("expected 1 reservation, got committed=%d reserved=%d", committed, reserved)
	}

	c.Rollback(dec, "BindFailed")
	if committed, reserved, _, _, _ := c.NodeUsage("n1"); committed != 0 || reserved != 0 {
		t.Fatalf("rollback did not release slot: committed=%d reserved=%d", committed, reserved)
	}

	// The slot is immediately reusable.
	dec2, err := c.Schedule(context.Background(), logr.Discard(), testInstance("ns", "i2", "uid-rb-2"), leastLoadedPlan)
	if err != nil {
		t.Fatalf("schedule after rollback failed: %v", err)
	}
	if dec2.NodeName() != "n1" {
		t.Fatalf("retry picked %q, want n1", dec2.NodeName())
	}
	c.Confirm(dec2, nil)
	if committed, _, _, _, _ := c.NodeUsage("n1"); committed != 1 {
		t.Fatalf("expected 1 committed after confirm, got %d", committed)
	}
}

// TestConcurrentBatchCapacityInvariant runs the exact A1 scenario at core
// scale: 20 nodes x capacity 10 = 200 slots, 200 instances competed for by
// many goroutines. Every instance must bind exactly once and no node may
// exceed capacity.
func TestConcurrentBatchCapacityInvariant(t *testing.T) {
	const nodes, capacity, instances, workers = 20, 10, 200, 16

	c := newTestCache(t, capacity)
	for i := 0; i < nodes; i++ {
		c.AddContainer(testNode(fmt.Sprintf("node-%02d", i), ""))
	}

	type outcome struct {
		uid  types.UID
		node string
		err  error
	}
	jobs := make(chan *v1alpha1.Instance, instances)
	for i := 0; i < instances; i++ {
		jobs <- testInstance("ns", fmt.Sprintf("inst-%03d", i), fmt.Sprintf("uid-batch-%03d", i))
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		mu       sync.Mutex
		results  []outcome
		bindings = make(map[types.UID]string)
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for inst := range jobs {
				dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
				if err != nil {
					mu.Lock()
					results = append(results, outcome{uid: inst.UID, err: err})
					mu.Unlock()
					continue
				}
				// Simulate the persistent write succeeding.
				c.Confirm(dec, nil)
				mu.Lock()
				results = append(results, outcome{uid: inst.UID, node: dec.NodeName()})
				if prev, ok := bindings[inst.UID]; ok {
					t.Errorf("instance %s bound twice: %s and %s", inst.UID, prev, dec.NodeName())
				}
				bindings[inst.UID] = dec.NodeName()
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	var noCap int
	for _, r := range results {
		if r.err != nil {
			var nc *NoCapacityError
			if errors.As(r.err, &nc) {
				noCap++
				continue
			}
			t.Fatalf("unexpected schedule error for %s: %v", r.uid, r.err)
		}
	}
	if noCap != 0 {
		t.Fatalf("expected all %d instances to fit (total capacity %d), got %d no-capacity", instances, nodes*capacity, noCap)
	}
	if len(bindings) != instances {
		t.Fatalf("bound UIDs = %d, want %d", len(bindings), instances)
	}

	perNode := make(map[string]int)
	for _, node := range bindings {
		perNode[node]++
	}
	if len(perNode) != nodes {
		t.Fatalf("used %d nodes, want %d", len(perNode), nodes)
	}
	for name, count := range perNode {
		if count > capacity {
			t.Errorf("node %s bound %d instances > capacity %d (oversell)", name, count, capacity)
		}
		committed, reserved, cap, explicit, ok := c.NodeUsage(name)
		if !ok || !explicit || cap != capacity {
			t.Fatalf("node %s usage metadata wrong: ok=%v explicit=%v cap=%d", name, ok, explicit, cap)
		}
		if committed != count || reserved != 0 {
			t.Errorf("node %s cache accounting committed=%d reserved=%d, want %d/0", name, committed, reserved, count)
		}
	}

	st := c.Stats()
	if st.CommittedBindings != instances || st.Reservations != 0 {
		t.Fatalf("stats mismatch: %+v", st)
	}
}

// TestConcurrentLastSlotOversubscription hammers a single last slot from many
// goroutines: exactly capacity placements may succeed.
func TestConcurrentLastSlotOversubscription(t *testing.T) {
	c := newTestCache(t, 10)
	c.AddContainer(testNode("only", ""))

	const total, workers = 100, 32
	jobs := make(chan int, total)
	for i := 0; i < total; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		succeeded int
		noCap     int
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				inst := testInstance("ns", fmt.Sprintf("x%d", i), fmt.Sprintf("uid-over-%d", i))
				dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
				if err != nil {
					var nc *NoCapacityError
					if errors.As(err, &nc) {
						mu.Lock()
						noCap++
						mu.Unlock()
						continue
					}
					t.Errorf("unexpected error: %v", err)
					continue
				}
				c.Confirm(dec, nil)
				mu.Lock()
				succeeded++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	if succeeded != 10 {
		t.Fatalf("successful bindings = %d, want exactly 10 (capacity)", succeeded)
	}
	if noCap != total-10 {
		t.Fatalf("no-capacity = %d, want %d", noCap, total-10)
	}
	committed, reserved, _, _, _ := c.NodeUsage("only")
	if committed != 10 || reserved != 0 {
		t.Fatalf("node usage committed=%d reserved=%d, want 10/0", committed, reserved)
	}
}

// TestCommittedNodeRefWinsConflict models the decision->persistence conflict:
// the cache holds a reservation on node-a while the cluster commits the same
// UID to node-b. ApplyInstance must make the committed value authoritative.
func TestCommittedNodeRefWinsConflict(t *testing.T) {
	c := newTestCache(t, 10)
	c.AddContainer(testNode("node-a", ""))
	c.AddContainer(testNode("node-b", ""))

	inst := testInstance("ns", "contested", "uid-conflict-1")
	dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
	if err != nil {
		t.Fatal(err)
	}
	if dec.NodeName() != "node-a" { // tie at zero -> name order
		t.Fatalf("expected initial decision node-a, got %s", dec.NodeName())
	}

	// Another path commits the instance to node-b first.
	committed := inst.DeepCopy()
	committed.Spec.NodeRef = &corev1.LocalObjectReference{Name: "node-b"}
	if err := c.ApplyInstance(committed); err != nil {
		t.Fatal(err)
	}
	c.Discard(dec) // controller discards its stale decision after adoption

	if ca, ra, _, _, ok := c.NodeUsage("node-a"); !ok || ca != 0 || ra != 0 {
		t.Fatalf("node-a should be empty after conflict resolution: c=%d r=%d ok=%v", ca, ra, ok)
	}
	cb, rb, _, _, ok := c.NodeUsage("node-b")
	if !ok || cb != 1 || rb != 0 {
		t.Fatalf("node-b should hold the committed binding: c=%d r=%d ok=%v", cb, rb, ok)
	}
	if st := c.Stats(); st.ConflictsTotal != 1 {
		t.Fatalf("expected 1 conflict counted, got %d", st.ConflictsTotal)
	}

	// Re-scheduling the same UID must refuse (already bound), never move it.
	_, err = c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
	var ab *AlreadyBoundError
	if !errors.As(err, &ab) || ab.NodeName != "node-b" {
		t.Fatalf("expected AlreadyBound node-b, got %v", err)
	}
}

// TestRemoveNodeReleasesOccupancy verifies A4 at the cache level.
func TestRemoveNodeReleasesOccupancy(t *testing.T) {
	c := newTestCache(t, 10)
	c.AddContainer(testNode("old-node", ""))
	c.AddContainer(testNode("new-node", ""))

	for i := 0; i < 5; i++ {
		inst := testInstance("ns", fmt.Sprintf("old-%d", i), fmt.Sprintf("uid-old-%d", i))
		bound := inst.DeepCopy()
		bound.Spec.NodeRef = &corev1.LocalObjectReference{Name: "old-node"}
		if err := c.ApplyInstance(bound); err != nil {
			t.Fatal(err)
		}
	}
	scheduleAndConfirm(t, c, testInstance("ns", "new-1", "uid-new-1")) // least loaded -> new-node

	if committed, _, _, _, ok := c.NodeUsage("old-node"); !ok || committed != 5 {
		t.Fatalf("old-node precondition wrong: committed=%d ok=%v", committed, ok)
	}

	if err := c.RemoveNode("old-node"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, ok := c.NodeUsage("old-node"); ok {
		t.Fatal("deleted node still present in cache")
	}

	// A new instance must schedule onto the remaining node rather than being
	// blocked by the deleted node's residual occupancy.
	dec, err := c.Schedule(context.Background(), logr.Discard(),
		testInstance("ns", "after-delete", "uid-after-delete"), leastLoadedPlan)
	if err != nil {
		t.Fatalf("schedule after node deletion failed: %v", err)
	}
	if dec.NodeName() != "new-node" {
		t.Fatalf("expected placement on new-node, got %s", dec.NodeName())
	}
	c.Confirm(dec, nil)
	if committed, _, _, _, _ := c.NodeUsage("new-node"); committed != 2 {
		t.Fatalf("new-node committed = %d, want 2", committed)
	}
}

// TestRestartRebuildsCommittedBindings verifies A7: a fresh cache rebuilt from
// committed NodeRefs counts occupancy exactly once and never reschedules bound
// instances.
func TestRestartRebuildsCommittedBindings(t *testing.T) {
	const capacity = 10
	committedInstances := make([]*v1alpha1.Instance, 0, capacity)
	for i := 0; i < capacity; i++ {
		inst := testInstance("ns", fmt.Sprintf("bound-%02d", i), fmt.Sprintf("uid-restart-%02d", i))
		inst.Spec.NodeRef = &corev1.LocalObjectReference{Name: "node-a"}
		committedInstances = append(committedInstances, inst)
	}

	// Simulate a restart with a brand-new cache.
	c := newTestCache(t, capacity)
	c.AddContainer(testNode("node-a", ""))
	c.AddContainer(testNode("node-b", ""))
	for _, inst := range committedInstances {
		if err := c.ApplyInstance(inst); err != nil {
			t.Fatal(err)
		}
		// Duplicate watch events must not double-count.
		if err := c.ApplyInstance(inst); err != nil {
			t.Fatal(err)
		}
	}

	committed, reserved, cap, explicit, ok := c.NodeUsage("node-a")
	if !ok || !explicit || cap != capacity || committed != capacity || reserved != 0 {
		t.Fatalf("post-restart node-a usage wrong: c=%d r=%d cap=%d ex=%v ok=%v", committed, reserved, cap, explicit, ok)
	}
	if st := c.Stats(); st.CommittedBindings != capacity {
		t.Fatalf("committed bindings = %d, want %d (no double occupancy)", st.CommittedBindings, capacity)
	}

	// The full node-a must be skipped; the new instance lands on node-b.
	dec, err := c.Schedule(context.Background(), logr.Discard(),
		testInstance("ns", "fresh-after-restart", "uid-restart-new"), leastLoadedPlan)
	if err != nil {
		t.Fatalf("schedule after restart failed: %v", err)
	}
	if dec.NodeName() != "node-b" {
		t.Fatalf("expected node-b (node-a full), got %s", dec.NodeName())
	}
	c.Confirm(dec, nil)

	// Re-reconciling an already-bound instance must not move it.
	_, err = c.Schedule(context.Background(), logr.Discard(), committedInstances[0], leastLoadedPlan)
	var ab *AlreadyBoundError
	if !errors.As(err, &ab) || ab.NodeName != "node-a" {
		t.Fatalf("bound instance must be recognized as already bound: %v", err)
	}
}

// TestPendingRetryAndCapacityRelease exercises the wait/retry bookkeeping.
func TestPendingRetryAndCapacityRelease(t *testing.T) {
	c := newTestCache(t, 1)
	c.SetRetryDelays(5*time.Millisecond, 50*time.Millisecond)
	c.AddContainer(testNode("n1", ""))

	holder := testInstance("ns", "holder", "uid-holder")
	scheduleAndConfirm(t, c, holder)

	waiter := testInstance("ns", "waiter", "uid-waiter")
	_, err := c.Schedule(context.Background(), logr.Discard(), waiter, leastLoadedPlan)
	var nc *NoCapacityError
	if !errors.As(err, &nc) {
		t.Fatalf("expected no capacity, got %v", err)
	}
	d1, err := c.BackoffDelay(waiter)
	if err != nil || d1 <= 0 {
		t.Fatalf("backoff delay = %v, err=%v", d1, err)
	}
	d2, _ := c.BackoffDelay(waiter)
	if d2 <= d1 {
		t.Fatalf("backoff should grow: d1=%v d2=%v", d1, d2)
	}
	names := c.PendingNames()
	if len(names) != 1 || names[0].Name != "waiter" {
		t.Fatalf("pending names = %v, want waiter", names)
	}

	// Capacity released by deleting the holder.
	if err := c.RemoveInstance(holder); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, ok := c.NodeUsage("n1"); ok {
		committed, reserved, _, _, _ := c.NodeUsage("n1")
		if committed != 0 || reserved != 0 {
			t.Fatalf("holder removal did not free slot: %d/%d", committed, reserved)
		}
	}

	dec, err := c.Schedule(context.Background(), logr.Discard(), waiter, leastLoadedPlan)
	if err != nil {
		t.Fatalf("waiter should schedule after release: %v", err)
	}
	if dec.NodeName() != "n1" {
		t.Fatalf("waiter landed on %s, want n1", dec.NodeName())
	}
	c.Confirm(dec, nil)
	if len(c.PendingNames()) != 0 {
		t.Fatalf("pending entries should be cleared after confirm: %v", c.PendingNames())
	}
}

// TestMixedCreateDeleteNoCacheLeak runs a long churn of create/bind/delete
// cycles plus node remove/re-add and asserts the cache returns to a clean
// baseline and reservation maps never accumulate.
func TestMixedCreateDeleteNoCacheLeak(t *testing.T) {
	c := newTestCache(t, 10)
	const nodeCount = 20
	for i := 0; i < nodeCount; i++ {
		c.AddContainer(testNode(fmt.Sprintf("node-%02d", i), ""))
	}

	type live struct {
		inst *v1alpha1.Instance
		dec  *Decision
	}
	liveSet := make(map[types.UID]*live)
	var order []types.UID
	counter := 0

	createOne := func() {
		counter++
		uid := types.UID(fmt.Sprintf("uid-churn-%06d", counter))
		inst := testInstance("ns", fmt.Sprintf("churn-%06d", counter), string(uid))
		dec, err := c.Schedule(context.Background(), logr.Discard(), inst, leastLoadedPlan)
		if err != nil {
			t.Fatalf("churn schedule failed: %v", err)
		}
		c.Confirm(dec, nil)
		liveSet[uid] = &live{inst: inst, dec: dec}
		order = append(order, uid)
	}
	deleteOldest := func() {
		if len(order) == 0 {
			return
		}
		uid := order[0]
		order = order[1:]
		l := liveSet[uid]
		delete(liveSet, uid)
		if err := c.RemoveInstance(l.inst); err != nil {
			t.Fatalf("remove churn instance: %v", err)
		}
	}

	// Fill to a steady working set below total capacity.
	for i := 0; i < 150; i++ {
		createOne()
	}
	for cycle := 0; cycle < 4000; cycle++ {
		deleteOldest()
		createOne()
		if cycle%500 == 499 {
			// Node churn: remove node-0 and re-add it; ApplyNode re-links the
			// records still bound to that name.
			if err := c.RemoveNode("node-00"); err != nil {
				t.Fatal(err)
			}
			c.AddContainer(testNode("node-00", ""))
		}
		st := c.Stats()
		if st.Reservations != 0 {
			t.Fatalf("cycle %d: leaked reservations=%d", cycle, st.Reservations)
		}
		if st.CommittedBindings != len(liveSet) {
			t.Fatalf("cycle %d: committed=%d but live=%d", cycle, st.CommittedBindings, len(liveSet))
		}
	}

	// Drain everything and remove nodes: all maps must return to baseline.
	for _, uid := range order {
		l := liveSet[uid]
		if err := c.RemoveInstance(l.inst); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < nodeCount; i++ {
		if err := c.RemoveNode(fmt.Sprintf("node-%02d", i)); err != nil {
			t.Fatal(err)
		}
	}
	st := c.Stats()
	if st.Nodes != 0 || st.Instances != 0 || st.CommittedBindings != 0 ||
		st.Reservations != 0 || st.Pending != 0 {
		t.Fatalf("cache leak after drain: %+v", st)
	}
}
