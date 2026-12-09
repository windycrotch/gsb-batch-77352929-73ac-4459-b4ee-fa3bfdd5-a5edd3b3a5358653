// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"
	"errors"
	"fmt"
	"sort"

	"github.com/go-logr/logr"
	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	"github.com/ironcore-dev/ironcore-net/internal/controllers/scheduler"
	"github.com/ironcore-dev/ironcore-net/internal/nodeaffinity"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/client-go/tools/events"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const (
	outOfCapacity = "OutOfCapacity"

	// bindFailedReason is recorded on pending entries when the persistent
	// NodeRef write fails and the reservation has been released.
	bindFailedReason = "BindFailed"
)

type SchedulerReconciler struct {
	client.Client
	events.EventRecorder
	Cache *scheduler.Cache

	// APIReader reads directly from the API server (bypassing the informer
	// cache). It is used to re-read an instance after a binding conflict so
	// that a concurrently committed NodeRef is observed even if the cache has
	// not converged yet. When nil the embedded client is used.
	APIReader client.Reader
}

//+kubebuilder:rbac:groups=core.apinet.ironcore.dev,resources=instances,verbs=get;list;watch;update;patch
//+kubebuilder:rbac:groups=core.apinet.ironcore.dev,resources=nodes,verbs=get;list;watch

func (r *SchedulerReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := ctrl.LoggerFrom(ctx)
	instance := &v1alpha1.Instance{}
	if err := r.Get(ctx, req.NamespacedName, instance); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	if !instance.DeletionTimestamp.IsZero() {
		// The delete event handler normally performs cleanup; reconcile here
		// makes the path idempotent for direct calls and restart races.
		if err := r.Cache.RemoveInstance(instance); err != nil {
			log.Error(err, "Error removing deleting instance from cache")
		}
		return ctrl.Result{}, nil
	}

	// A committed NodeRef is authoritative: bound instances are never
	// rescheduled to another node (A2/A7). Converge the cache with the
	// cluster state and stop.
	if instance.Spec.NodeRef != nil && instance.Spec.NodeRef.Name != "" {
		if err := r.Cache.ApplyInstance(instance); err != nil {
			log.Error(err, "Error applying assigned instance to cache")
		}
		return ctrl.Result{}, nil
	}

	return r.scheduleAndBind(ctx, log, instance)
}

// scheduleAndBind runs the atomic scheduling decision, persists the chosen
// NodeRef with an optimistic concurrency check and drives bounded retries for
// every unresolved instance.
func (r *SchedulerReconciler) scheduleAndBind(
	ctx context.Context,
	log logr.Logger,
	inst *v1alpha1.Instance,
) (ctrl.Result, error) {
	decision, err := r.Cache.Schedule(ctx, log, inst, r.planForInstance)
	if err != nil {
		var noCapacityErr *scheduler.NoCapacityError
		if errors.As(err, &noCapacityErr) {
			r.emitOutOfCapacity(inst, noCapacityErr)
			// Re-queue with exponential backoff so a full cluster or a
			// temporarily unsatisfiable constraint is retried within a
			// bounded, observable time instead of hanging forever.
			delay, backoffErr := r.Cache.BackoffDelay(inst)
			if backoffErr != nil {
				return ctrl.Result{}, backoffErr
			}
			log.V(1).Info("Instance cannot be scheduled yet; will retry",
				"Reason", noCapacityErr.Reason, "RequeueAfter", delay,
				"Candidates", noCapacityErr.Candidates, "Feasible", noCapacityErr.Feasible)
			return ctrl.Result{RequeueAfter: delay}, nil
		}

		var alreadyBoundErr *scheduler.AlreadyBoundError
		if errors.As(err, &alreadyBoundErr) {
			// The cache remembers a committed binding that the freshly read
			// object did not show. Re-read through the API reader and converge.
			latest := &v1alpha1.Instance{}
			reader := r.apiReader()
			if getErr := reader.Get(ctx, client.ObjectKeyFromObject(inst), latest); getErr == nil {
				if latest.Spec.NodeRef != nil && latest.Spec.NodeRef.Name != "" {
					if applyErr := r.Cache.ApplyInstance(latest); applyErr != nil {
						log.Error(applyErr, "Error adopting already-bound instance")
					}
				}
			} else {
				log.Error(getErr, "Error re-reading already-bound instance")
			}
			return ctrl.Result{}, nil
		}

		// A planning error (e.g. an invalid label selector) is returned so the
		// controller-runtime rate limiter retries the reconcile. No capacity was
		// claimed.
		return ctrl.Result{}, fmt.Errorf("error scheduling instance: %w", err)
	}

	log.Info("Determined node to schedule on",
		"NodeName", decision.NodeName(),
		"Token", decision.Token(),
	)

	if err := r.bindDecision(ctx, log, inst, decision); err != nil {
		log.Error(err, "Binding failed; releasing capacity reservation and scheduling retry")
		// Release the claimed slot immediately so other instances can use it.
		r.Cache.Rollback(decision, bindFailedReason)
		delay, backoffErr := r.Cache.BackoffDelay(inst)
		if backoffErr != nil {
			return ctrl.Result{}, backoffErr
		}
		return ctrl.Result{RequeueAfter: delay}, nil
	}

	return ctrl.Result{}, nil
}

func (r *SchedulerReconciler) emitOutOfCapacity(inst *v1alpha1.Instance, nc *scheduler.NoCapacityError) {
	reason := outOfCapacity
	note := fmt.Sprintf("No nodes available to schedule %s/%s (reason=%s)", inst.Namespace, inst.Name, nc.Reason)
	if nc.Reason == scheduler.NoCapacityFull {
		note = fmt.Sprintf("All %d candidate node(s) are at capacity for %s/%s", nc.Candidates, inst.Namespace, inst.Name)
	}
	r.Eventf(inst, nil, corev1.EventTypeNormal, reason, "Scheduling", note)
}

func (r *SchedulerReconciler) apiReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// bindDecision persists the NodeRef. The merge patch carries the instance's
// resourceVersion as an optimistic lock so a concurrent committed binding is
// rejected as a conflict instead of overwritten. On any failure the instance
// is re-read from the API server: if a NodeRef was committed (by this write
// after a transport error or by another scheduler path), that committed value
// wins and the reservation is reconciled to it.
func (r *SchedulerReconciler) bindDecision(
	ctx context.Context,
	log logr.Logger,
	inst *v1alpha1.Instance,
	decision *scheduler.Decision,
) error {
	targetNode := decision.NodeName()

	base := inst.DeepCopy()
	desired := inst.DeepCopy()
	desired.Spec.NodeRef = &corev1.LocalObjectReference{Name: targetNode}

	patch := client.MergeFromWithOptions(base, client.MergeFromWithOptimisticLock{})
	patchErr := r.Patch(ctx, desired, patch)
	if patchErr == nil {
		// The patch succeeded; `desired` now reflects the persisted object.
		r.Cache.Confirm(decision, desired)
		log.Info("Successfully bound instance to node", "NodeName", targetNode)
		return nil
	}

	// The write failed or conflicted. The cluster's committed NodeRef is the
	// final arbiter.
	latest := &v1alpha1.Instance{}
	if getErr := r.apiReader().Get(ctx, client.ObjectKeyFromObject(inst), latest); getErr != nil {
		return fmt.Errorf("error patching instance %s/%s to node %s: %w; re-get failed: %v",
			inst.Namespace, inst.Name, targetNode, patchErr, getErr)
	}

	if latest.Spec.NodeRef != nil && latest.Spec.NodeRef.Name != "" {
		committedNode := latest.Spec.NodeRef.Name
		switch {
		case committedNode == targetNode:
			// The binding to our chosen node is committed (the patch error may
			// have been a response/transport failure). Adopt it as committed.
			r.Cache.Confirm(decision, latest)
			log.Info("Binding to decided node is committed despite patch error; adopting",
				"NodeName", committedNode)
		default:
			// Another path committed the instance to a different node. The
			// committed NodeRef wins: ApplyInstance removes our reservation
			// and accounts the authoritative binding; discard the decision.
			if err := r.Cache.ApplyInstance(latest); err != nil {
				log.Error(err, "Error adopting committed NodeRef")
			}
			r.Cache.Discard(decision)
			log.Info("Committed NodeRef wins over scheduling decision",
				"Instance", klog.KObj(latest),
				"DecidedNode", targetNode,
				"CommittedNode", committedNode,
			)
		}
		return nil
	}

	// The instance is still unassigned: propagate the patch error so the
	// caller releases the reservation and retries.
	return fmt.Errorf("error patching instance %s/%s: %w", inst.Namespace, inst.Name, patchErr)
}

// planForInstance runs the affinity / anti-affinity / topology filters against
// the consistent cache view and ranks surviving nodes by least used (ties by
// name for deterministic decisions). The Cache performs the atomic capacity
// claim over the returned order.
func (r *SchedulerReconciler) planForInstance(
	ctx context.Context,
	log logr.Logger,
	inst *v1alpha1.Instance,
	nodes []*scheduler.ContainerInfo,
) ([]*scheduler.ContainerInfo, error) {
	_ = ctx

	filters := []func(logr.Logger, *v1alpha1.Instance, []*scheduler.ContainerInfo) ([]*scheduler.ContainerInfo, error){
		r.filterNodesByAffinity,
		r.filterNodesByInstanceAntiAffinity,
		r.filterNodesByTopology,
	}

	// Each filter is evaluated against the full view (its counting semantics
	// depend on all nodes) and results are intersected, matching the original
	// pipeline.
	matching := sets.New(nodes...)
	for _, filter := range filters {
		res, err := filter(log, inst, nodes)
		if err != nil {
			return nil, err
		}
		matching = matching.Intersection(sets.New(res...))
		if matching.Len() == 0 {
			return nil, nil
		}
	}

	ordered := matching.UnsortedList()
	sort.SliceStable(ordered, func(i, j int) bool {
		a, b := ordered[i], ordered[j]
		if a.NumInstances() != b.NumInstances() {
			return a.NumInstances() < b.NumInstances()
		}
		return a.Node().Name < b.Node().Name
	})
	return ordered, nil
}

func (r *SchedulerReconciler) filterNodesByAffinity(
	log logr.Logger,
	inst *v1alpha1.Instance,
	nodes []*scheduler.ContainerInfo,
) ([]*scheduler.ContainerInfo, error) {
	if inst.Spec.Affinity == nil || inst.Spec.Affinity.NodeAffinity == nil {
		// Short circuit if no affinity is specified.
		return nodes, nil
	}

	nodeAffinity := nodeaffinity.GetRequiredNodeAffinity(inst)

	var filtered []*scheduler.ContainerInfo
	for _, node := range nodes {
		ok, err := nodeAffinity.Match(node.Node())
		if err != nil {
			log.Info("Node affinity match error", "Error", err)
			continue
		}
		if !ok {
			continue
		}

		filtered = append(filtered, node)
	}
	return filtered, nil
}

func (r *SchedulerReconciler) getExistingAntiAffinityCounts(inst *v1alpha1.Instance, nodes []*scheduler.ContainerInfo) (map[topologyPair]int, error) {
	tpCount := make(map[topologyPair]int)
	for _, n := range nodes {
		node := n.Node()

		for _, i := range n.Instances() {
			existingInst := i.Instance()
			if existingInst.Namespace != inst.Namespace {
				// Don't include instances from different namespaces.
				continue
			}

			if existingInst.Spec.Affinity == nil || existingInst.Spec.Affinity.InstanceAntiAffinity == nil {
				// Don't include instances that have no instance anti-affinity.
				continue
			}

			antiAffinity := existingInst.Spec.Affinity.InstanceAntiAffinity
			for _, term := range antiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
				sel, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
				if err != nil {
					return nil, err
				}

				if sel.Matches(labels.Set(inst.Labels)) {
					tpValue, ok := node.Labels[term.TopologyKey]
					if !ok {
						continue
					}

					tpCount[topologyPair{term.TopologyKey, tpValue}] += 1
				}
			}
		}
	}
	return tpCount, nil
}

func (r *SchedulerReconciler) getIncomingAntiAffinityCounts(inst *v1alpha1.Instance, nodes []*scheduler.ContainerInfo) (map[topologyPair]int, error) {
	tpCount := make(map[topologyPair]int)
	if inst.Spec.Affinity == nil || inst.Spec.Affinity.InstanceAntiAffinity == nil {
		return tpCount, nil
	}

	antiAffinity := inst.Spec.Affinity.InstanceAntiAffinity

	for _, n := range nodes {
		node := n.Node()

		for _, i := range n.Instances() {
			existingInst := i.Instance()
			if existingInst.Namespace != inst.Namespace {
				// Don't include instances from different namespaces.
				continue
			}

			for _, term := range antiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
				sel, err := metav1.LabelSelectorAsSelector(term.LabelSelector)
				if err != nil {
					return nil, err
				}

				if sel.Matches(labels.Set(existingInst.Labels)) {
					tpValue, ok := node.Labels[term.TopologyKey]
					if !ok {
						continue
					}

					tpCount[topologyPair{term.TopologyKey, tpValue}] += 1
				}
			}
		}
	}
	return tpCount, nil
}

func (r *SchedulerReconciler) filterNodesByInstanceAntiAffinity(
	log logr.Logger,
	inst *v1alpha1.Instance,
	nodes []*scheduler.ContainerInfo,
) ([]*scheduler.ContainerInfo, error) {
	existingAntiAffinityCounts, err := r.getExistingAntiAffinityCounts(inst, nodes)
	if err != nil {
		return nil, err
	}

	incomingAntiAffinityCounts, err := r.getIncomingAntiAffinityCounts(inst, nodes)
	if err != nil {
		return nil, err
	}

	var filtered []*scheduler.ContainerInfo
	for _, n := range nodes {
		if !satisfyInstanceAntiAffinity(inst, incomingAntiAffinityCounts, n) {
			continue
		}

		if !satisfyExistingInstanceAntiAffinity(existingAntiAffinityCounts, n) {
			continue
		}

		filtered = append(filtered, n)
	}
	return filtered, nil
}

func satisfyExistingInstanceAntiAffinity(
	existingAntiAffinityCounts map[topologyPair]int,
	nodeInfo *scheduler.ContainerInfo,
) bool {
	if len(existingAntiAffinityCounts) == 0 {
		return true
	}

	for topologyKey, topologyValue := range nodeInfo.Node().Labels {
		tp := topologyPair{key: topologyKey, value: topologyValue}
		if existingAntiAffinityCounts[tp] > 0 {
			return false
		}
	}
	return true
}

func satisfyInstanceAntiAffinity(
	inst *v1alpha1.Instance,
	antiAffinityCounts map[topologyPair]int,
	nodeInfo *scheduler.ContainerInfo,
) bool {
	if len(antiAffinityCounts) == 0 {
		return true
	}

	if inst.Spec.Affinity == nil || inst.Spec.Affinity.InstanceAntiAffinity == nil {
		return true
	}

	for _, term := range inst.Spec.Affinity.InstanceAntiAffinity.RequiredDuringSchedulingIgnoredDuringExecution {
		if topologyValue, ok := nodeInfo.Node().Labels[term.TopologyKey]; ok {
			tp := topologyPair{key: term.TopologyKey, value: topologyValue}
			if antiAffinityCounts[tp] > 0 {
				return false
			}
		}
	}
	return true
}

// topologySpreadConstraint is an internal version for v1.TopologySpreadConstraint
// and where the selector is parsed.
type topologySpreadConstraint struct {
	MaxSkew     int32
	TopologyKey string
	Selector    labels.Selector
	MinDomains  int32
}

// nodeLabelsMatchSpreadConstraints checks if ALL topology keys in spread Constraints are present in node labels.
func nodeLabelsMatchSpreadConstraints(nodeLabels map[string]string, constraints []topologySpreadConstraint) bool {
	for _, c := range constraints {
		if _, ok := nodeLabels[c.TopologyKey]; !ok {
			return false
		}
	}
	return true
}

func buildTopologySpreadConstraint(constraint *v1alpha1.TopologySpreadConstraint) (*topologySpreadConstraint, error) {
	sel, err := metav1.LabelSelectorAsSelector(constraint.LabelSelector)
	if err != nil {
		return nil, err
	}

	return &topologySpreadConstraint{
		MaxSkew:     constraint.MaxSkew,
		TopologyKey: constraint.TopologyKey,
		Selector:    sel,
		MinDomains:  1,
	}, nil
}

func buildTopologySpreadConstraints(constraints []v1alpha1.TopologySpreadConstraint) ([]topologySpreadConstraint, error) {
	var res []topologySpreadConstraint
	for i := range constraints {
		constraint := &constraints[i]
		c, err := buildTopologySpreadConstraint(constraint)
		if err != nil {
			return nil, err
		}

		res = append(res, *c)
	}
	return res, nil
}

type topologyPair struct {
	key   string
	value string
}

type criticalPath struct {
	value string
	count int
}

func (r *SchedulerReconciler) filterNodesByTopology(
	log logr.Logger,
	inst *v1alpha1.Instance,
	nodes []*scheduler.ContainerInfo,
) ([]*scheduler.ContainerInfo, error) {
	_ = log
	if inst.Spec.TopologySpreadConstraints == nil {
		// Short circuit if no topology spread constraints are specified.
		return nodes, nil
	}

	constraints, err := buildTopologySpreadConstraints(inst.Spec.TopologySpreadConstraints)
	if err != nil {
		return nil, err
	}

	var (
		tpCounts = make(map[topologyPair]int)
		tpNodes  []*scheduler.ContainerInfo
	)
	for _, n := range nodes {
		node := n.Node()
		if !nodeLabelsMatchSpreadConstraints(node.Labels, constraints) {
			continue
		}

		tpNodes = append(tpNodes, n)
		for _, c := range constraints {
			pair := topologyPair{key: c.TopologyKey, value: node.Labels[c.TopologyKey]}
			count := countInstancesMatchSelector(n.Instances(), c.Selector, inst.Namespace)
			tpCounts[pair] += count
		}
	}

	var (
		tpKeyToCriticalPath = make(map[string]criticalPath)
	)
	for pair, count := range tpCounts {
		cur, ok := tpKeyToCriticalPath[pair.key]
		if ok && cur.count < count {
			continue
		}

		tpKeyToCriticalPath[pair.key] = criticalPath{
			value: pair.value,
			count: count,
		}
	}

	var filtered []*scheduler.ContainerInfo
	for _, n := range tpNodes {
		node := n.Node()

		ok := true
		for _, c := range constraints {
			tpKey := c.TopologyKey
			tpVal := node.Labels[tpKey]

			minCount := tpKeyToCriticalPath[tpKey].count
			selfCount := 0
			if c.Selector.Matches(labels.Set(inst.Labels)) {
				selfCount = 1
			}

			pair := topologyPair{key: tpKey, value: tpVal}
			matchCount := 0
			if tpCount, ok := tpCounts[pair]; ok {
				matchCount = tpCount
			}

			skew := matchCount + selfCount - minCount
			if skew > int(c.MaxSkew) {
				ok = false
				break
			}
		}
		if !ok {
			continue
		}

		filtered = append(filtered, n)
	}
	return filtered, nil
}

func countInstancesMatchSelector(instInfos []*scheduler.InstanceInfo, selector labels.Selector, namespace string) int {
	if selector.Empty() {
		return 0
	}
	count := 0
	for _, i := range instInfos {
		if !i.Instance().DeletionTimestamp.IsZero() || i.Instance().Namespace != namespace {
			continue
		}
		if selector.Matches(labels.Set(i.Instance().Labels)) {
			count++
		}
	}
	return count
}

func (r *SchedulerReconciler) instanceNotAssignedPredicate() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		instance := obj.(*v1alpha1.Instance)
		return instance.Spec.NodeRef == nil
	})
}

// enqueuePending re-queues every instance currently waiting for a retry so that
// cluster events (node recovery, capacity release) trigger immediate
// rescheduling instead of waiting for the backoff timer.
func (r *SchedulerReconciler) enqueuePending(queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	for _, nn := range r.Cache.PendingNames() {
		queue.Add(ctrl.Request{NamespacedName: nn})
	}
}

func (r *SchedulerReconciler) handleNode() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			node := evt.Object.(*v1alpha1.Node)
			log := ctrl.LoggerFrom(ctx)

			r.Cache.AddContainer(node)

			// A new node may provide the capacity waiting instances need.
			// List all unassigned instances and enqueue them; the pending set
			// is the precise wake list for later updates/deletes.
			instanceList := &v1alpha1.InstanceList{}
			if err := r.List(ctx, instanceList); err != nil {
				log.Error(err, "Error listing instances for new node")
				r.enqueuePending(queue)
				return
			}

			for _, instance := range instanceList.Items {
				if !instance.DeletionTimestamp.IsZero() {
					continue
				}
				if instance.Spec.NodeRef != nil {
					continue
				}

				queue.Add(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(&instance)})
			}
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldNode := evt.ObjectOld.(*v1alpha1.Node)
			newNode := evt.ObjectNew.(*v1alpha1.Node)
			r.Cache.UpdateContainer(oldNode, newNode)

			// Node status/labels/capacity changes (e.g. recovery or a capacity
			// annotation update) must wake waiting instances promptly.
			r.enqueuePending(queue)
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			node := evt.Object.(*v1alpha1.Node)
			log := ctrl.LoggerFrom(ctx)

			// Removing the node drops all occupancy accounted to it, releasing
			// its capacity so later instances land on remaining nodes.
			if err := r.Cache.RemoveContainer(node); err != nil {
				log.Error(err, "Error removing container from cache")
			}

			// Wake instances that may now fit on the remaining nodes.
			r.enqueuePending(queue)
		},
	}
}

func (r *SchedulerReconciler) isInstanceAssigned() predicate.Predicate {
	return predicate.NewPredicateFuncs(func(obj client.Object) bool {
		instance := obj.(*v1alpha1.Instance)
		return instance.Spec.NodeRef != nil
	})
}

func (r *SchedulerReconciler) handleAssignedInstances() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			if err := r.Cache.AddInstance(instance); err != nil {
				log.Error(err, "Error adding instance to cache")
			}
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldInstance := evt.ObjectOld.(*v1alpha1.Instance)
			newInstance := evt.ObjectNew.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			if oldInstance.ResourceVersion == newInstance.ResourceVersion {
				return
			}

			// The committed NodeRef is immutable by admission; ApplyInstance
			// reconciles the cache to the cluster value (cluster wins).
			if err := r.Cache.UpdateInstance(oldInstance, newInstance); err != nil {
				log.Error(err, "Error updating instance in cache")
			}
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			// Deleting a bound instance releases its node occupancy (A6).
			if err := r.Cache.RemoveInstance(instance); err != nil {
				log.Error(err, "Error removing instance from cache")
			}

			// Capacity was released: wake every waiting instance immediately.
			r.enqueuePending(queue)
		},
	}
}

func (r *SchedulerReconciler) handleUnassignedInstance() handler.EventHandler {
	return handler.Funcs{
		CreateFunc: func(ctx context.Context, evt event.CreateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			queue.Add(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(instance)})
		},
		UpdateFunc: func(ctx context.Context, evt event.UpdateEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldInstance := evt.ObjectOld.(*v1alpha1.Instance)
			newInstance := evt.ObjectNew.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			if oldInstance.ResourceVersion == newInstance.ResourceVersion {
				return
			}

			isAssumed, err := r.Cache.IsAssumedInstance(newInstance)
			if err != nil {
				log.Error(err, "Error checking whether instance is assumed", "Instance", klog.KObj(newInstance))
			}
			if isAssumed {
				return
			}

			queue.Add(ctrl.Request{NamespacedName: client.ObjectKeyFromObject(newInstance)})
		},
		DeleteFunc: func(ctx context.Context, evt event.DeleteEvent, queue workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			instance := evt.Object.(*v1alpha1.Instance)
			log := ctrl.LoggerFrom(ctx)

			// An unscheduled instance disappearing must not leave pending or
			// record state behind (cache-entry leak guard).
			if err := r.Cache.RemoveInstance(instance); err != nil {
				log.Error(err, "Error removing deleted unassigned instance from cache")
			}
		},
	}
}

func (r *SchedulerReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(controller.Options{
			// A single reconcile worker serializes the scheduling algorithm;
			// the cache mutex additionally makes the atomic claim safe for
			// direct/concurrent use.
			MaxConcurrentReconciles: 1,
		}).
		Named("instance-scheduler").
		Watches(
			&v1alpha1.Instance{},
			r.handleUnassignedInstance(),
			builder.WithPredicates(
				r.instanceNotAssignedPredicate(),
			),
		).
		Watches(
			&v1alpha1.Instance{},
			r.handleAssignedInstances(),
			builder.WithPredicates(
				r.isInstanceAssigned(),
			),
		).
		Watches(
			&v1alpha1.Node{},
			r.handleNode(),
		).
		Complete(r)
}
