// SPDX-FileCopyrightText: Contributors to the IronCore project
// SPDX-License-Identifier: Apache-2.0

package controllers

import (
	"context"

	"github.com/ironcore-dev/ironcore-net/api/core/v1alpha1"
	"github.com/ironcore-dev/ironcore-net/apimachinery/api/net"
	cclient "sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/ironcore-dev/ironcore-net/internal/controllers/scheduler"
	. "github.com/ironcore-dev/ironcore/utils/testing"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	. "sigs.k8s.io/controller-runtime/pkg/envtest/komega"
)

var _ = Describe("Scheduler", func() {
	ns := SetupNamespace(&k8sClient)

	BeforeEach(func() {
		By("waiting for the scheduler cache to report no nodes")
		snapshot := schedulerCache.Snapshot()
		Eventually(func() []*scheduler.ContainerInfo {
			snapshot.Update()
			return snapshot.ListNodes()
		}).Should(BeEmpty())
	})

	Context("when a node is present", func() {
		node := SetupNode()

		It("should set the instance's node ref to the available node", func(ctx SpecContext) {
			By("creating a load balancer instance")
			loadBalancerInstance := &v1alpha1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:    ns.Name,
					GenerateName: "lb-inst-",
				},
				Spec: v1alpha1.InstanceSpec{
					Type:             v1alpha1.InstanceTypeLoadBalancer,
					LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
					IPs:              []net.IP{net.MustParseIP("10.0.0.1")},
				},
			}
			Expect(k8sClient.Create(ctx, loadBalancerInstance)).To(Succeed())

			By("waiting for the load balancer instance to be scheduled")
			Eventually(Object(loadBalancerInstance)).Should(HaveField("Spec.NodeRef", &corev1.LocalObjectReference{
				Name: node.Name,
			}))
		})
	})

	Context("when nodes with multiple topologies are present", func() {
		const (
			zoneKey = "apinet.ironcore.dev/zone"
			zoneA   = "zone-a"
			zoneB   = "zone-b"
		)
		var (
			zoneANode1 = SetupNodeWithLabels(map[string]string{
				zoneKey: zoneA,
			})
			zoneBNode1 = SetupNodeWithLabels(map[string]string{
				zoneKey: zoneB,
			})
		)

		It("should not schedule an instance if the instance anti affinity forbids it", func(ctx SpecContext) {
			By("creating three instances to spread over the zone topology")
			for i := 0; i < 3; i++ {
				inst := &v1alpha1.Instance{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:    ns.Name,
						GenerateName: "inst-",
						Labels: map[string]string{
							"topology-test": "",
						},
					},
					Spec: v1alpha1.InstanceSpec{
						Type:             v1alpha1.InstanceTypeLoadBalancer,
						LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
						IPs:              []net.IP{net.MustParseIP("10.0.0.1")},
						Affinity: &v1alpha1.Affinity{
							InstanceAntiAffinity: &v1alpha1.InstanceAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1alpha1.InstanceAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchLabels: map[string]string{"topology-test": ""},
										},
										TopologyKey: zoneKey,
									},
								},
							},
						},
					},
				}
				Expect(k8sClient.Create(ctx, inst)).To(Succeed())
			}

			By("waiting for two to be scheduled while one being unscheduled")
			haveAllInstancesScheduledExceptOne := HaveField("Items", ConsistOf(
				HaveField("Spec.NodeRef", &corev1.LocalObjectReference{Name: zoneANode1.Name}),
				HaveField("Spec.NodeRef", &corev1.LocalObjectReference{Name: zoneBNode1.Name}),
				HaveField("Spec.NodeRef", BeNil()),
			))
			Eventually(ObjectList(&v1alpha1.InstanceList{}, cclient.InNamespace(ns.Name))).Should(haveAllInstancesScheduledExceptOne)

			By("asserting it stays that way")
			Consistently(ObjectList(&v1alpha1.InstanceList{}, cclient.InNamespace(ns.Name))).Should(haveAllInstancesScheduledExceptOne)
		})
	})

	Context("when two nodes in the same topology are present", func() {
		const (
			zoneKey = "apinet.ironcore.dev/zone"
			zone    = "the-zone"
		)
		var (
			zoneNode1 = SetupNodeWithLabels(map[string]string{
				zoneKey: zone,
			})
			zoneNode2 = SetupNodeWithLabels(map[string]string{
				zoneKey: zone,
			})
		)
		It("should not schedule an instance if instance-anti-affinity forbids it if node-affinity is there", func(ctx SpecContext) {
			newInstWithNodeAffinity := func(nodeName string) *v1alpha1.Instance {
				return &v1alpha1.Instance{
					ObjectMeta: metav1.ObjectMeta{
						Namespace:    ns.Name,
						GenerateName: "inst-",
						Labels: map[string]string{
							"topology-test": "",
						},
					},
					Spec: v1alpha1.InstanceSpec{
						Type:             v1alpha1.InstanceTypeLoadBalancer,
						LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
						IPs:              []net.IP{net.MustParseIP("10.0.0.1")},
						Affinity: &v1alpha1.Affinity{
							NodeAffinity: &v1alpha1.NodeAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: &v1alpha1.NodeSelector{
									NodeSelectorTerms: []v1alpha1.NodeSelectorTerm{
										{
											MatchFields: []v1alpha1.NodeSelectorRequirement{
												{
													Key:      "metadata.name",
													Operator: v1alpha1.NodeSelectorOpIn,
													Values:   []string{nodeName},
												},
											},
										},
									},
								},
							},
							InstanceAntiAffinity: &v1alpha1.InstanceAntiAffinity{
								RequiredDuringSchedulingIgnoredDuringExecution: []v1alpha1.InstanceAffinityTerm{
									{
										LabelSelector: &metav1.LabelSelector{
											MatchLabels: map[string]string{"topology-test": ""},
										},
										TopologyKey: zoneKey,
									},
								},
							},
						},
					},
				}
			}

			By("creating two instances")
			inst1 := newInstWithNodeAffinity(zoneNode1.Name)
			inst2 := newInstWithNodeAffinity(zoneNode2.Name)
			Expect(k8sClient.Create(ctx, inst1)).To(Succeed())
			Expect(k8sClient.Create(ctx, inst2)).To(Succeed())

			By("waiting for one to be scheduled while one is unscheduled")
			haveAllInstancesScheduledExceptOne := HaveField("Items", ConsistOf(
				HaveField("Spec.NodeRef", Not(BeNil())),
				HaveField("Spec.NodeRef", BeNil()),
			))
			Eventually(ObjectList(&v1alpha1.InstanceList{}, cclient.InNamespace(ns.Name))).Should(haveAllInstancesScheduledExceptOne)

			By("asserting it stays that way")
			Consistently(ObjectList(&v1alpha1.InstanceList{}, cclient.InNamespace(ns.Name))).Should(haveAllInstancesScheduledExceptOne)
		})
	})

	Context("when no node is present", func() {
		It("leave the instance's node ref empty", func(ctx SpecContext) {
			By("creating a load balancer instance")
			loadBalancerInstance := &v1alpha1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:    ns.Name,
					GenerateName: "lb-inst-",
				},
				Spec: v1alpha1.InstanceSpec{
					Type:             v1alpha1.InstanceTypeLoadBalancer,
					LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
					IPs:              []net.IP{net.MustParseIP("10.0.0.1")},
				},
			}
			Expect(k8sClient.Create(ctx, loadBalancerInstance)).To(Succeed())

			By("waiting for the load balancer instance to be scheduled")
			Consistently(Object(loadBalancerInstance)).Should(HaveField("Spec.NodeRef", BeNil()))
		})
	})

	Context("when a node declares a scheduling capacity", func() {
		capacityNode := SetupNodeWithAnnotations(map[string]string{
			scheduler.CapacityAnnotation: "2",
		})

		newCapacityInstance := func(prefix string) *v1alpha1.Instance {
			return &v1alpha1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:    ns.Name,
					GenerateName: prefix,
				},
				Spec: v1alpha1.InstanceSpec{
					Type:             v1alpha1.InstanceTypeLoadBalancer,
					LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
					IPs:              []net.IP{net.MustParseIP("10.0.0.2")},
				},
			}
		}

		drainSchedulerEvents := func() []string {
			var msgs []string
			for {
				select {
				case msg := <-schedulerEventRecorder.Events:
					msgs = append(msgs, msg)
				default:
					return msgs
				}
			}
		}

		countBoundAndUnbound := func(g Gomega, ctx context.Context) (boundToCapacity, unbound int) {
			list := &v1alpha1.InstanceList{}
			g.Expect(k8sClient.List(ctx, list, cclient.InNamespace(ns.Name))).To(Succeed())
			for i := range list.Items {
				inst := &list.Items[i]
				switch {
				case inst.Spec.NodeRef != nil && inst.Spec.NodeRef.Name == capacityNode.Name:
					boundToCapacity++
				case inst.Spec.NodeRef == nil:
					unbound++
				}
			}
			return boundToCapacity, unbound
		}

		It("binds at most the declared capacity under batch creation and emits an OutOfCapacity event", func(ctx SpecContext) {
			// Clear events produced by earlier specs so the assertion below only
			// observes this spec's capacity exhaustion.
			drainSchedulerEvents()

			By("creating five instances against a node with capacity two")
			for i := 0; i < 5; i++ {
				Expect(k8sClient.Create(ctx, newCapacityInstance("cap-inst-"))).To(Succeed())
			}

			By("waiting for exactly two bindings and three unscheduled instances")
			Eventually(func(g Gomega) {
				bound, unbound := countBoundAndUnbound(g, ctx)
				g.Expect(bound).To(Equal(2))
				g.Expect(unbound).To(Equal(3))
			}).Should(Succeed())

			By("asserting an observable OutOfCapacity event")
			Eventually(drainSchedulerEvents).Should(ContainElement(ContainSubstring(outOfCapacity)))

			By("asserting the capacity invariant stays stable")
			Consistently(func(g Gomega) {
				bound, _ := countBoundAndUnbound(g, ctx)
				g.Expect(bound).To(BeNumerically("<=", 2))
			}).Should(Succeed())
		})

		It("schedules waiting instances after bound instances are deleted and capacity is released", func(ctx SpecContext) {
			drainSchedulerEvents()

			By("creating three instances against a node with capacity two")
			for i := 0; i < 3; i++ {
				Expect(k8sClient.Create(ctx, newCapacityInstance("release-inst-"))).To(Succeed())
			}

			By("waiting for two bindings and one waiting instance")
			Eventually(func(g Gomega) {
				bound, unbound := countBoundAndUnbound(g, ctx)
				g.Expect(bound).To(Equal(2))
				g.Expect(unbound).To(Equal(1))
			}).Should(Succeed())

			By("deleting one bound instance to release a slot")
			list := &v1alpha1.InstanceList{}
			Expect(k8sClient.List(ctx, list, cclient.InNamespace(ns.Name))).To(Succeed())
			var victim *v1alpha1.Instance
			for i := range list.Items {
				inst := &list.Items[i]
				if inst.Spec.NodeRef != nil && inst.Spec.NodeRef.Name == capacityNode.Name {
					victim = inst.DeepCopy()
					break
				}
			}
			Expect(victim).NotTo(BeNil())
			Expect(k8sClient.Delete(ctx, victim)).To(Succeed())

			By("waiting for the remaining instances to all be bound to the node")
			Eventually(func(g Gomega) {
				bound, unbound := countBoundAndUnbound(g, ctx)
				// The deleted instance is gone from the list: two remaining
				// instances, both bound after the waiter is retried/woken.
				g.Expect(bound).To(Equal(2))
				g.Expect(unbound).To(Equal(0))
			}).Should(Succeed())
		})
	})

	Context("when a node carrying instances is deleted", func() {
		doomedNode := SetupNodeWithAnnotations(map[string]string{
			scheduler.CapacityAnnotation: "1",
		})
		survivorNode := SetupNode()

		It("releases the deleted node occupancy and places new instances on remaining nodes", func(ctx SpecContext) {
			By("creating an instance bound to the doomed node")
			first := &v1alpha1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:    ns.Name,
					GenerateName: "node-del-first-",
				},
				Spec: v1alpha1.InstanceSpec{
					Type:             v1alpha1.InstanceTypeLoadBalancer,
					LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
					IPs:              []net.IP{net.MustParseIP("10.0.0.3")},
				},
			}
			Expect(k8sClient.Create(ctx, first)).To(Succeed())
			Eventually(Object(first)).Should(HaveField("Spec.NodeRef", &corev1.LocalObjectReference{
				Name: doomedNode.Name,
			}))

			By("deleting the node")
			Expect(k8sClient.Delete(ctx, doomedNode)).To(Succeed())

			By("creating a new instance that must land on the surviving node")
			second := &v1alpha1.Instance{
				ObjectMeta: metav1.ObjectMeta{
					Namespace:    ns.Name,
					GenerateName: "node-del-second-",
				},
				Spec: v1alpha1.InstanceSpec{
					Type:             v1alpha1.InstanceTypeLoadBalancer,
					LoadBalancerType: v1alpha1.LoadBalancerTypePublic,
					IPs:              []net.IP{net.MustParseIP("10.0.0.4")},
				},
			}
			Expect(k8sClient.Create(ctx, second)).To(Succeed())
			Eventually(Object(second)).Should(HaveField("Spec.NodeRef", &corev1.LocalObjectReference{
				Name: survivorNode.Name,
			}))
		})
	})
})
