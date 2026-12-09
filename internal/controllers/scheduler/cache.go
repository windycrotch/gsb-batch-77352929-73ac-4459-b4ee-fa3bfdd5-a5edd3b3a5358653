// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package scheduler

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/klog/v2"
)

// CapacityAnnotation is the optional annotation on a Node that declares the
// maximum number of Instances that may be bound to that Node. When absent the
// cache falls back to the configured default capacity; a default capacity of
// zero means that no scheduler-enforced limit is applied (the historical
// behavior). A value of "0" explicitly forbids placements on the node.
const CapacityAnnotation = "apinet.ironcore.dev/node-capacity"

// ReservationTTL bounds how long an in-flight reservation may live without
// being confirmed or rolled back. Reservations are normally request-scoped and
// released synchronously; the reaper only guards against leaked state.
const ReservationTTL = 30 * time.Second

const (
	// DefaultRetryBaseDelay is the initial backoff for an unschedulable or
	// failed binding.
	DefaultRetryBaseDelay = 100 * time.Millisecond
	// DefaultRetryMaxDelay caps the exponential backoff.
	DefaultRetryMaxDelay = 2 * time.Second

	reaperInterval = time.Second
)

type CacheStrategy interface {
	Key(instance *v1alpha1.Instance) (types.UID, error)
	ContainerKey(instance *v1alpha1.Instance) string
}

type defaultCacheStrategy struct{}

var DefaultCacheStrategy CacheStrategy = defaultCacheStrategy{}

func (defaultCacheStrategy) Key(instance *v1alpha1.Instance) (types.UID, error) {
	uid := instance.GetUID()
	if uid == "" {
		return "", fmt.Errorf("instance has no UID")
	}
	return uid, nil
}

func (defaultCacheStrategy) ContainerKey(instance *v1alpha1.Instance) string {
	if instance.Spec.NodeRef == nil {
		return ""
	}
	return instance.Spec.NodeRef.Name
}

// InstanceInfo is a read-only view of an accounted instance.
type InstanceInfo struct {
	instance *v1alpha1.Instance
}

func (i *InstanceInfo) Instance() *v1alpha1.Instance {
	return i.instance
}

// ContainerInfo is a consistent read-only view of a Node together with the
// instances accounted to it. The count includes both authoritatively committed
// bindings and in-flight reservations, so a planning view never ignores a claim
// made by a concurrent scheduling decision.
type ContainerInfo struct {
	node             *v1alpha1.Node
	capacity         int
	capacityExplicit bool
	instances        map[types.UID]*InstanceInfo
}

func newContainerInfo(node *v1alpha1.Node) *ContainerInfo {
	return &ContainerInfo{
		node:      node,
		instances: make(map[types.UID]*InstanceInfo),
	}
}

func (n *ContainerInfo) Node() *v1alpha1.Node {
	return n.node
}

// Capacity returns the resolved allocatable capacity of the node. When
// CapacityExplicit is false the node is not capacity-limited.
func (n *ContainerInfo) Capacity() int {
	return n.capacity
}

// CapacityExplicit reports whether an enforced capacity limit is configured.
func (n *ContainerInfo) CapacityExplicit() bool {
	return n.capacityExplicit
}

// NumInstances returns the number of accounted instances (committed plus
// reserved). This is the value used for least-loaded scoring and the capacity
// check.
func (n *ContainerInfo) NumInstances() int {
	return len(n.instances)
}

func (n *ContainerInfo) Instances() []*InstanceInfo {
	return slices.Collect(maps.Values(n.instances))
}

func (n *ContainerInfo) shallowCopy() *ContainerInfo {
	return &ContainerInfo{
		node:             n.node,
		capacity:         n.capacity,
		capacityExplicit: n.capacityExplicit,
		instances:        maps.Clone(n.instances),
	}
}

// CapacityResolver resolves the schedulable capacity of a node. When ok is
// false the cache falls back to its configured default capacity.
type CapacityResolver func(node *v1alpha1.Node) (capacity int, ok bool)

// AnnotationCapacityResolver reads CapacityAnnotation. Invalid or negative
// values are ignored (ok=false) so a malformed annotation never blocks
// scheduling.
func AnnotationCapacityResolver(node *v1alpha1.Node) (int, bool) {
	if node == nil || node.Annotations == nil {
		return 0, false
	}
	raw, ok := node.Annotations[CapacityAnnotation]
	if !ok {
		return 0, false
	}
	var capacity int
	if _, err := fmt.Sscanf(raw, "%d", &capacity); err != nil || capacity < 0 {
		return 0, false
	}
	return capacity, true
}

// NoCapacityReason classifies why no placement was possible.
type NoCapacityReason string

const (
	// NoCapacityNoNodes means no candidate node survived the affinity /
	// anti-affinity / topology filters (or no active node exists).
	NoCapacityNoNodes NoCapacityReason = "NoNodes"
	// NoCapacityFull means every candidate node is at its capacity.
	NoCapacityFull NoCapacityReason = "CapacityFull"
)

// NoCapacityError is returned by Schedule when the instance cannot be placed.
type NoCapacityError struct {
	Reason     NoCapacityReason
	Message    string
	Candidates int
	Feasible   int
}

func (e *NoCapacityError) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("scheduler: no capacity (reason=%s candidates=%d feasible=%d)", e.Reason, e.Candidates, e.Feasible)
}

// AlreadyBoundError is returned by Schedule when the instance already has a
// committed NodeRef. Callers must adopt the committed binding instead of
// scheduling the instance again.
type AlreadyBoundError struct {
	NodeName string
}

func (e *AlreadyBoundError) Error() string {
	return fmt.Sprintf("instance is already bound to node %q", e.NodeName)
}

// Reservation is an atomic scheduling claim held between the scheduling
// decision and the persistent NodeRef write.
type Reservation struct {
	Token     uint64
	UID       types.UID
	NodeName  string
	Instance  *v1alpha1.Instance
	CreatedAt time.Time

	// legacy marks reservations created through the compatibility
	// AssumeInstance API.
	legacy bool
	// bindingFinished is used by the legacy assume/finish/forget flow.
	bindingFinished bool
}

// Decision is the outcome of a successful Cache.Schedule call.
type Decision struct {
	reservation *Reservation
}

// NodeName is the claimed target node.
func (d *Decision) NodeName() string {
	if d == nil || d.reservation == nil {
		return ""
	}
	return d.reservation.NodeName
}

// UID is the claimed instance UID.
func (d *Decision) UID() types.UID {
	if d == nil || d.reservation == nil {
		return ""
	}
	return d.reservation.UID
}

// Token identifies the reservation (used in tests and diagnostics).
func (d *Decision) Token() uint64 {
	if d == nil || d.reservation == nil {
		return 0
	}
	return d.reservation.Token
}

// Reservation exposes the underlying claim (diagnostics/tests).
func (d *Decision) Reservation() *Reservation {
	if d == nil {
		return nil
	}
	return d.reservation
}

// PlanFunc filters and ranks the consistent candidate view. It runs while the
// cache write lock is held, so the view cannot change between ranking and the
// atomic capacity claim. Implementations must only read the passed
// ContainerInfo values and must not call back into the Cache (that would
// self-deadlock). The returned slice is expected in preference order (best
// first); the Cache walks it and claims the first node that still has free
// capacity.
type PlanFunc func(ctx context.Context, log logr.Logger, inst *v1alpha1.Instance, nodes []*ContainerInfo) ([]*ContainerInfo, error)

// DecisionStats is emitted through the optional DecisionObserver after every
// scheduling decision.
type DecisionStats struct {
	Duration time.Duration
	NodeName string
	Token    uint64
	UID      types.UID
	Err      error
	Reason   NoCapacityReason
}

// DecisionObserver receives one callback per Schedule call.
type DecisionObserver func(DecisionStats)

type pendingState struct {
	key         types.UID
	namespace   string
	name        string
	attempts    int
	reason      string
	nextRetryAt time.Time
	updatedAt   time.Time
}

type instanceRecord struct {
	instance *v1alpha1.Instance
	nodeName string
}

type nodeState struct {
	node      *v1alpha1.Node
	committed map[types.UID]*v1alpha1.Instance
	reserved  map[types.UID]*Reservation
}

func newNodeState(node *v1alpha1.Node) *nodeState {
	return &nodeState{
		node:      node,
		committed: make(map[types.UID]*v1alpha1.Instance),
		reserved:  make(map[types.UID]*Reservation),
	}
}

// Stats is a point-in-time summary of cache occupancy (used by tests and the
// stress harness to prove absence of leaks).
type Stats struct {
	Nodes               int
	ActiveNodes         int
	Instances           int
	CommittedBindings   int
	Reservations        int
	Pending             int
	DecisionsTotal      uint64
	DecisionsSucceeded  uint64
	DecisionsNoCapacity uint64
	ConflictsTotal      uint64
}

// Cache is the authoritative scheduler state. All mutating and decision paths
// are serialized by mu so the capacity invariant holds even when Schedule is
// driven by concurrent callers. The controller additionally runs a single
// reconcile worker; the mutex makes the core safe for direct harness use and
// future multi-worker operation.
type Cache struct {
	mu sync.RWMutex

	log      logr.Logger
	strategy CacheStrategy

	nodes   map[string]*nodeState
	records map[types.UID]*instanceRecord
	pending map[types.UID]*pendingState
	assumed setsSet[types.UID]

	capacityResolver CapacityResolver
	defaultCapacity  int // 0 => unlimited unless resolver says otherwise
	retryBaseDelay   time.Duration
	retryMaxDelay    time.Duration
	now              func() time.Time

	nextToken uint64

	decisionsTotal      uint64
	decisionsSucceeded  uint64
	decisionsNoCapacity uint64
	conflictsTotal      uint64

	observer DecisionObserver
}

// setsSet is a tiny alias to avoid importing the sets package for one field.
type setsSet[T comparable] map[T]struct{}

func newSetsSet[T comparable]() setsSet[T] { return make(setsSet[T]) }

func (s setsSet[T]) Has(v T) bool { _, ok := s[v]; return ok }
func (s setsSet[T]) Insert(v T)   { s[v] = struct{}{} }
func (s setsSet[T]) Delete(v T)   { delete(s, v) }

// NewCache creates a scheduler cache. The node-capacity annotation resolver is
// installed by default so the CapacityAnnotation is honored out of the box;
// nodes without an explicit capacity are unlimited unless SetDefaultCapacity
// is used.
func NewCache(log logr.Logger, strategy CacheStrategy) *Cache {
	if strategy == nil {
		strategy = DefaultCacheStrategy
	}
	return &Cache{
		log:              log,
		strategy:         strategy,
		nodes:            make(map[string]*nodeState),
		records:          make(map[types.UID]*instanceRecord),
		pending:          make(map[types.UID]*pendingState),
		assumed:          newSetsSet[types.UID](),
		capacityResolver: AnnotationCapacityResolver,
		retryBaseDelay:   DefaultRetryBaseDelay,
		retryMaxDelay:    DefaultRetryMaxDelay,
		now:              time.Now,
	}
}

// SetCapacityResolver overrides the capacity resolution function. Pass nil to
// disable annotation/resolver resolution (the default capacity applies).
func (c *Cache) SetCapacityResolver(resolver CapacityResolver) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.capacityResolver = resolver
}

// SetDefaultCapacity sets the capacity used for nodes that do not resolve an
// explicit capacity. A value <= 0 means unlimited.
func (c *Cache) SetDefaultCapacity(capacity int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.defaultCapacity = capacity
}

// DefaultCapacity returns the configured default capacity.
func (c *Cache) DefaultCapacity() int {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.defaultCapacity
}

// SetRetryDelays configures the exponential backoff bounds used for retries.
func (c *Cache) SetRetryDelays(base, max time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if base > 0 {
		c.retryBaseDelay = base
	}
	if max > 0 {
		c.retryMaxDelay = max
	}
}

// SetDecisionObserver installs a callback invoked after every scheduling
// decision (success or no-capacity).
func (c *Cache) SetDecisionObserver(observer DecisionObserver) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.observer = observer
}

// SetClock overrides the clock (primarily for deterministic tests).
func (c *Cache) SetClock(now func() time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if now != nil {
		c.now = now
	}
}

func (c *Cache) clockNow() time.Time {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.nowLocked()
}

// nowLocked returns the current clock time; callers must hold c.mu (read or
// write lock).
func (c *Cache) nowLocked() time.Time {
	if c.now == nil {
		return time.Now()
	}
	return c.now()
}

// Snapshot is a consistent point-in-time view of the active nodes.
type Snapshot struct {
	cache     *Cache
	nodes     map[string]*ContainerInfo
	nodesList []*ContainerInfo
}

// Update rebuilds the snapshot from the current cache state. Nodes whose Node
// object has been deleted are excluded so their orphaned accounting can never
// be a scheduling candidate.
func (s *Snapshot) Update() {
	s.cache.mu.RLock()
	defer s.cache.mu.RUnlock()

	s.nodes = make(map[string]*ContainerInfo, len(s.cache.nodes))
	s.nodesList = make([]*ContainerInfo, 0, len(s.cache.nodes))
	for key, ns := range s.cache.nodes {
		if ns.node == nil {
			continue
		}
		capacity, explicit := s.cache.resolveCapacityLocked(ns.node)
		ci := newContainerInfo(ns.node)
		ci.capacity = capacity
		ci.capacityExplicit = explicit
		for uid, inst := range ns.committed {
			ci.instances[uid] = &InstanceInfo{instance: inst}
		}
		for uid, res := range ns.reserved {
			ci.instances[uid] = &InstanceInfo{instance: res.Instance}
		}
		s.nodes[key] = ci
		s.nodesList = append(s.nodesList, ci)
	}
}

func (s *Snapshot) NumNodes() int { return len(s.nodesList) }

func (s *Snapshot) ListNodes() []*ContainerInfo { return s.nodesList }

func (s *Snapshot) GetNode(name string) (*ContainerInfo, error) {
	node, ok := s.nodes[name]
	if !ok {
		return nil, fmt.Errorf("node %q not found", name)
	}
	return node, nil
}

// Snapshot returns a fresh consistent snapshot.
func (c *Cache) Snapshot() *Snapshot {
	snapshot := &Snapshot{cache: c}
	snapshot.Update()
	return snapshot
}

func (c *Cache) resolveCapacityLocked(node *v1alpha1.Node) (capacity int, explicit bool) {
	if c.capacityResolver != nil && node != nil {
		if cap, ok := c.capacityResolver(node); ok {
			return cap, true
		}
	}
	if c.defaultCapacity > 0 {
		return c.defaultCapacity, true
	}
	return 0, false
}

func (c *Cache) hasCapacityLocked(ns *nodeState) bool {
	capacity, explicit := c.resolveCapacityLocked(ns.node)
	if !explicit {
		return true
	}
	used := len(ns.committed) + len(ns.reserved)
	return used < capacity
}

// Schedule runs the planner against a consistent view and atomically reserves
// the chosen node's next free slot. The returned Decision must be confirmed
// with Confirm after the persistent write succeeds or released with
// Rollback/Discard on failure.
//
// Concurrency: the whole plan+claim critical section holds c.mu, so concurrent
// callers can never reserve the same capacity slot twice and the capacity
// invariant holds under concurrent batch creation.
func (c *Cache) Schedule(ctx context.Context, log logr.Logger, inst *v1alpha1.Instance, plan PlanFunc) (*Decision, error) {
	start := time.Now()
	stats := DecisionStats{}
	defer func() {
		stats.Duration = time.Since(start)
		if c.observer != nil {
			c.observer(stats)
		}
	}()

	key, err := c.strategy.Key(inst)
	if err != nil {
		stats.Err = err
		return nil, err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	stats.UID = key

	// Idempotent re-entry: a live claim for this UID is returned instead of
	// claiming a second slot (A2: one instance never binds twice).
	if existing := c.reservationForUIDLocked(key); existing != nil {
		stats.NodeName = existing.NodeName
		stats.Token = existing.Token
		return &Decision{reservation: existing}, nil
	}

	// An already-committed instance must never be scheduled elsewhere.
	if rec, ok := c.records[key]; ok && rec.nodeName != "" {
		err := &AlreadyBoundError{NodeName: rec.nodeName}
		stats.Err = err
		return nil, err
	}

	view := c.buildViewLocked()

	ordered, err := plan(ctx, log, inst, view)
	if err != nil {
		stats.Err = err
		return nil, err
	}

	candidates := len(ordered)
	if candidates == 0 {
		c.decisionsTotal++
		c.decisionsNoCapacity++
		c.upsertPendingLocked(key, inst, string(NoCapacityNoNodes))
		ncErr := &NoCapacityError{
			Reason:     NoCapacityNoNodes,
			Candidates: 0,
			Message:    "no nodes satisfy affinity/anti-affinity/topology filters or no node is active",
		}
		stats.Err = ncErr
		stats.Reason = ncErr.Reason
		return nil, ncErr
	}

	var feasible int
	for _, ci := range ordered {
		ns := c.nodes[ci.Node().Name]
		if ns == nil || ns.node == nil {
			continue
		}
		if !c.hasCapacityLocked(ns) {
			continue
		}
		feasible++

		c.nextToken++
		res := &Reservation{
			Token:     c.nextToken,
			UID:       key,
			NodeName:  ns.node.Name,
			Instance:  inst.DeepCopy(),
			CreatedAt: c.nowLocked(),
		}
		res.Instance.Spec.NodeRef = &corev1.LocalObjectReference{Name: ns.node.Name}
		ns.reserved[key] = res
		c.assumed.Insert(key)

		c.decisionsTotal++
		c.decisionsSucceeded++
		stats.NodeName = res.NodeName
		stats.Token = res.Token
		return &Decision{reservation: res}, nil
	}

	c.decisionsTotal++
	c.decisionsNoCapacity++
	c.upsertPendingLocked(key, inst, string(NoCapacityFull))
	ncErr := &NoCapacityError{
		Reason:     NoCapacityFull,
		Candidates: candidates,
		Feasible:   feasible,
		Message:    fmt.Sprintf("all %d candidate node(s) are at capacity", candidates),
	}
	stats.Err = ncErr
	stats.Reason = ncErr.Reason
	return nil, ncErr
}

func (c *Cache) buildViewLocked() []*ContainerInfo {
	view := make([]*ContainerInfo, 0, len(c.nodes))
	for _, ns := range c.nodes {
		if ns.node == nil {
			continue
		}
		capacity, explicit := c.resolveCapacityLocked(ns.node)
		ci := newContainerInfo(ns.node)
		ci.capacity = capacity
		ci.capacityExplicit = explicit
		for uid, inst := range ns.committed {
			ci.instances[uid] = &InstanceInfo{instance: inst}
		}
		for uid, res := range ns.reserved {
			ci.instances[uid] = &InstanceInfo{instance: res.Instance}
		}
		view = append(view, ci)
	}
	return view
}

func (c *Cache) reservationForUIDLocked(key types.UID) *Reservation {
	for _, ns := range c.nodes {
		if res, ok := ns.reserved[key]; ok {
			return res
		}
	}
	return nil
}

// Confirm converts a successful reservation into authoritative committed
// occupancy. The persistent object (with NodeRef set) may be supplied; the
// later watch event converges the exact resource version via ApplyInstance.
func (c *Cache) Confirm(decision *Decision, committed *v1alpha1.Instance) {
	if decision == nil || decision.reservation == nil {
		return
	}
	res := decision.reservation

	c.mu.Lock()
	defer c.mu.Unlock()

	ns, ok := c.nodes[res.NodeName]
	if !ok {
		// Node was removed while the bind was in flight. The written Instance
		// watch event re-establishes committed accounting through ApplyInstance;
		// keep the record so restart/reconcile recognition stays correct.
		c.records[res.UID] = &instanceRecord{instance: committedOrRes(res, committed), nodeName: res.NodeName}
		c.assumed.Delete(res.UID)
		delete(c.pending, res.UID)
		return
	}

	delete(ns.reserved, res.UID)
	obj := committed
	if obj == nil || obj.Spec.NodeRef == nil || obj.Spec.NodeRef.Name == "" {
		obj = res.Instance
	}
	ns.committed[res.UID] = obj
	c.records[res.UID] = &instanceRecord{instance: obj, nodeName: res.NodeName}
	c.assumed.Delete(res.UID)
	delete(c.pending, res.UID)
}

func committedOrRes(res *Reservation, committed *v1alpha1.Instance) *v1alpha1.Instance {
	if committed != nil {
		return committed
	}
	return res.Instance
}

// Rollback releases a reservation after a failed persistent write so the slot
// is immediately available again. The instance stays pending and is retried
// with backoff.
func (c *Cache) Rollback(decision *Decision, reason string) {
	if decision == nil || decision.reservation == nil {
		return
	}
	res := decision.reservation

	c.mu.Lock()
	defer c.mu.Unlock()

	if ns, ok := c.nodes[res.NodeName]; ok {
		delete(ns.reserved, res.UID)
	}
	c.assumed.Delete(res.UID)
	c.upsertPendingLocked(res.UID, res.Instance, reason)
	c.gcNodeIfEmptyLocked(res.NodeName)
}

// Discard drops a reservation without recording a retry (used when the bind
// path discovered a committed NodeRef that wins).
func (c *Cache) Discard(decision *Decision) {
	if decision == nil || decision.reservation == nil {
		return
	}
	res := decision.reservation
	c.mu.Lock()
	defer c.mu.Unlock()
	if ns, ok := c.nodes[res.NodeName]; ok {
		delete(ns.reserved, res.UID)
	}
	c.assumed.Delete(res.UID)
	c.gcNodeIfEmptyLocked(res.NodeName)
}

// ApplyNode inserts or updates a Node. Existing occupancy maps are preserved so
// watch event ordering (instances before nodes at startup) cannot lose
// committed bindings; records referencing the node are re-linked.
func (c *Cache) ApplyNode(node *v1alpha1.Node) {
	if node == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	ns, ok := c.nodes[node.Name]
	if !ok {
		ns = newNodeState(node)
		c.nodes[node.Name] = ns
	}
	ns.node = node

	// Re-link any committed records that were accounted to this name while
	// the node object was not yet known (startup ordering or a name reuse).
	for uid, rec := range c.records {
		if rec.nodeName != node.Name {
			continue
		}
		if _, isCommitted := ns.committed[uid]; !isCommitted {
			ns.committed[uid] = rec.instance
		}
	}
}

// AddContainer is the compatibility alias for ApplyNode used by the node
// create event handler.
func (c *Cache) AddContainer(node *v1alpha1.Node) { c.ApplyNode(node) }

// UpdateContainer is the compatibility alias for ApplyNode used by the node
// update event handler.
func (c *Cache) UpdateContainer(_, newNode *v1alpha1.Node) { c.ApplyNode(newNode) }

// RemoveNode deletes the Node and ALL occupancy accounted to it, releasing the
// capacity the deleted node was holding so it can never leak into later
// scheduling decisions (A4). Instances still carrying a committed NodeRef to
// the deleted node remain known objects and are never rescheduled elsewhere.
func (c *Cache) RemoveNode(name string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.nodes[name]; !ok {
		// Idempotent: a delete event may arrive after the cache already dropped
		// the node (e.g. duplicated events).
		return nil
	}
	delete(c.nodes, name)
	return nil
}

// RemoveContainer is the compatibility alias for RemoveNode.
func (c *Cache) RemoveContainer(node *v1alpha1.Node) error {
	if node == nil {
		return nil
	}
	return c.RemoveNode(node.Name)
}

// ApplyInstance reflects an instance from an informer event or a direct read.
// Assigned instances are treated as authoritative committed bindings: any
// in-flight reservation for the same UID is reconciled to the committed
// NodeRef (the cluster wins on conflict). Unassigned instances are tracked
// without occupying any node.
func (c *Cache) ApplyInstance(instance *v1alpha1.Instance) error {
	if instance == nil {
		return fmt.Errorf("instance is nil")
	}
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if !instance.DeletionTimestamp.IsZero() {
		c.removeInstanceStateLocked(key)
		return nil
	}

	if instance.Spec.NodeRef == nil || instance.Spec.NodeRef.Name == "" {
		// Unassigned: record the latest object and make sure it holds no
		// occupancy anywhere (e.g. a stale reservation from a failed bind).
		c.records[key] = &instanceRecord{instance: instance, nodeName: ""}
		c.clearOccupancyLocked(key)
		return nil
	}

	nodeName := instance.Spec.NodeRef.Name
	c.records[key] = &instanceRecord{instance: instance, nodeName: nodeName}
	delete(c.pending, key)
	c.assumed.Delete(key)

	ns, ok := c.nodes[nodeName]
	if !ok {
		// Node event has not been observed yet (common during startup list
		// ordering). Create an orphan state; ApplyNode later merges into it.
		ns = newNodeState(nil)
		c.nodes[nodeName] = ns
	}

	// Reconcile any reservation for this UID against the committed NodeRef:
	// the cluster's committed value always wins.
	for _, other := range c.nodes {
		if res, ok := other.reserved[key]; ok {
			delete(other.reserved, key)
			if res.NodeName != nodeName {
				c.conflictsTotal++
				c.log.Info("Committed NodeRef differs from scheduling decision; committed binding wins",
					"InstanceKey", key,
					"DecidedNode", res.NodeName,
					"CommittedNode", nodeName,
					klog.KObj(instance),
				)
			}
		}
	}

	ns.committed[key] = instance
	return nil
}

// AddInstance is the compatibility alias for ApplyInstance used by the
// assigned-instance create event handler.
func (c *Cache) AddInstance(instance *v1alpha1.Instance) error {
	return c.ApplyInstance(instance)
}

// UpdateInstance applies an updated instance. In this system the NodeRef of a
// bound instance is immutable by admission, so a NodeRef difference is a
// conflict that must resolve to the committed value.
func (c *Cache) UpdateInstance(_, newInstance *v1alpha1.Instance) error {
	return c.ApplyInstance(newInstance)
}

// RemoveInstance removes all state and occupancy for an instance. It is
// idempotent so duplicated delete events are safe.
func (c *Cache) RemoveInstance(instance *v1alpha1.Instance) error {
	if instance == nil {
		return nil
	}
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.removeInstanceStateLocked(key)
	return nil
}

func (c *Cache) removeInstanceStateLocked(key types.UID) {
	if rec, ok := c.records[key]; ok && rec.nodeName != "" {
		if ns, ok := c.nodes[rec.nodeName]; ok {
			delete(ns.committed, key)
			delete(ns.reserved, key)
			c.gcNodeIfEmptyLocked(rec.nodeName)
		}
	}
	c.clearOccupancyLocked(key)
	delete(c.records, key)
	delete(c.pending, key)
	c.assumed.Delete(key)
}

func (c *Cache) clearOccupancyLocked(key types.UID) {
	for name, ns := range c.nodes {
		delete(ns.reserved, key)
		delete(ns.committed, key)
		c.gcNodeIfEmptyLocked(name)
	}
}

func (c *Cache) gcNodeIfEmptyLocked(name string) {
	ns, ok := c.nodes[name]
	if !ok {
		return
	}
	if ns.node == nil && len(ns.committed) == 0 && len(ns.reserved) == 0 {
		delete(c.nodes, name)
	}
}

// IsAssumedInstance reports whether the instance currently holds an active
// claim (reservation or legacy assumption). Event handlers use it to avoid
// queueing an update for an instance whose binding is in flight.
func (c *Cache) IsAssumedInstance(instance *v1alpha1.Instance) (bool, error) {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return false, err
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.assumed.Has(key) {
		return true, nil
	}
	return c.reservationForUIDLocked(key) != nil, nil
}

// AssumeInstance preserves the legacy assume API: it records the instance as
// claimed on the NodeRef already set on the object. New code should use
// Schedule + Decision instead.
func (c *Cache) AssumeInstance(instance *v1alpha1.Instance) error {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}
	containerKey := c.strategy.ContainerKey(instance)
	if containerKey == "" {
		return fmt.Errorf("instance %s has no NodeRef, cannot be assumed", key)
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.records[key]; ok {
		return fmt.Errorf("instance %s(%v) is already known in the cache, so can't be assumed", key, klog.KObj(instance))
	}

	ns, ok := c.nodes[containerKey]
	if !ok {
		ns = newNodeState(nil)
		c.nodes[containerKey] = ns
	}
	res := &Reservation{
		Token:     0,
		UID:       key,
		NodeName:  containerKey,
		Instance:  instance.DeepCopy(),
		CreatedAt: c.nowLocked(),
		legacy:    true,
	}
	ns.reserved[key] = res
	c.assumed.Insert(key)
	c.records[key] = &instanceRecord{instance: instance.DeepCopy(), nodeName: containerKey}
	return nil
}

// ForgetInstance preserves the legacy failure path: it releases a legacy
// assumption so the instance can be retried.
func (c *Cache) ForgetInstance(instance *v1alpha1.Instance) error {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	res := c.reservationForUIDLocked(key)
	if res == nil {
		return fmt.Errorf("instance %s(%v) wasn't assumed so cannot be forgotten", key, klog.KObj(instance))
	}
	if ns, ok := c.nodes[res.NodeName]; ok {
		delete(ns.reserved, key)
	}
	c.assumed.Delete(key)
	delete(c.records, key)
	c.upsertPendingLocked(key, instance, "BindFailed")
	c.gcNodeIfEmptyLocked(res.NodeName)
	return nil
}

// FinishBinding preserves the legacy binding-completion signal. It marks a
// legacy assumption as finished so the reaper can expire it once the watch
// event has converged the authoritative state.
func (c *Cache) FinishBinding(instance *v1alpha1.Instance) error {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return err
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	for _, ns := range c.nodes {
		if res, ok := ns.reserved[key]; ok && res.legacy {
			res.bindingFinished = true
		}
	}
	return nil
}

// BackoffDelay records a failed/unschedulable attempt and returns the next
// retry delay using exponential backoff bounded by the configured maximum.
func (c *Cache) BackoffDelay(instance *v1alpha1.Instance) (time.Duration, error) {
	key, err := c.strategy.Key(instance)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	p := c.pending[key]
	if p == nil {
		p = &pendingState{key: key}
		c.pending[key] = p
	}
	p.namespace = instance.Namespace
	p.name = instance.Name
	p.attempts++
	p.updatedAt = c.nowLocked()

	base := c.retryBaseDelay
	if base <= 0 {
		base = DefaultRetryBaseDelay
	}
	max := c.retryMaxDelay
	if max <= 0 {
		max = DefaultRetryMaxDelay
	}
	delay := base
	for i := 1; i < p.attempts; i++ {
		delay *= 2
		if delay >= max {
			delay = max
			break
		}
	}
	if delay > max {
		delay = max
	}
	p.nextRetryAt = p.updatedAt.Add(delay)
	return delay, nil
}

// PendingNames returns the namespaced names of instances currently waiting
// for scheduling retry. Event handlers use it to wake waiters immediately.
func (c *Cache) PendingNames() []types.NamespacedName {
	c.mu.RLock()
	defer c.mu.RUnlock()

	out := make([]types.NamespacedName, 0, len(c.pending))
	for _, p := range c.pending {
		if p.name == "" {
			continue
		}
		out = append(out, types.NamespacedName{Namespace: p.namespace, Name: p.name})
	}
	return out
}

// NodeUsage returns committed count, reserved count and resolved capacity for
// a node. ok is false when the node is unknown.
func (c *Cache) NodeUsage(name string) (committed, reserved, capacity int, explicit bool, ok bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	ns, ok := c.nodes[name]
	if !ok {
		return 0, 0, 0, false, false
	}
	capacity, explicit = c.resolveCapacityLocked(ns.node)
	return len(ns.committed), len(ns.reserved), capacity, explicit, true
}

// Stats returns a point-in-time summary of cache occupancy.
func (c *Cache) Stats() Stats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	st := Stats{
		Nodes:               len(c.nodes),
		Instances:           len(c.records),
		Pending:             len(c.pending),
		DecisionsTotal:      c.decisionsTotal,
		DecisionsSucceeded:  c.decisionsSucceeded,
		DecisionsNoCapacity: c.decisionsNoCapacity,
		ConflictsTotal:      c.conflictsTotal,
	}
	for _, ns := range c.nodes {
		if ns.node != nil {
			st.ActiveNodes++
		}
		st.CommittedBindings += len(ns.committed)
		st.Reservations += len(ns.reserved)
	}
	return st
}

func (c *Cache) upsertPendingLocked(key types.UID, inst *v1alpha1.Instance, reason string) *pendingState {
	p := c.pending[key]
	if p == nil {
		p = &pendingState{key: key}
		c.pending[key] = p
	}
	if inst != nil {
		p.namespace = inst.Namespace
		p.name = inst.Name
	}
	if reason != "" {
		p.reason = reason
	}
	p.updatedAt = c.nowLocked()
	return p
}

// Start runs the defensive reaper until the context is cancelled. It satisfies
// manager.Runnable so the cache can be added to the controller-manager.
func (c *Cache) Start(ctx context.Context) error {
	wait.UntilWithContext(ctx, func(context.Context) {
		c.reap()
	}, reaperInterval)
	return nil
}

// reap removes leaked reservations and expires finished legacy assumptions.
func (c *Cache) reap() {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := c.nowLocked()
	cutoff := now.Add(-ReservationTTL)
	for name, ns := range c.nodes {
		for uid, res := range ns.reserved {
			switch {
			case res.legacy && res.bindingFinished:
				// Legacy assume flow: binding completed and the watch event is
				// expected to have converged authoritative state; expire the
				// assumption just like the original cleanupAssumedInstances.
				delete(ns.reserved, uid)
				c.assumed.Delete(uid)
				if rec, ok := c.records[uid]; ok && rec.nodeName == res.NodeName {
					delete(c.records, uid)
				}
				c.upsertPendingLocked(uid, res.Instance, "AssumptionExpired")
			case res.CreatedAt.Before(cutoff):
				c.log.Info("Reaping stale scheduling reservation", "Node", name, "InstanceKey", uid)
				delete(ns.reserved, uid)
				c.assumed.Delete(uid)
				c.upsertPendingLocked(uid, res.Instance, "StaleReservation")
			}
		}
		c.gcNodeIfEmptyLocked(name)
	}
}
