package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The resolve of a pass", func() {
	DescribeTable("selects the entry in the precedence order of the types, not in the order of the list",
		func(ctx SpecContext, selected, other v1alpha1.IncidentType) {
			name := uniqueName("select")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, validatedFailure(other, name), validatedFailure(selected, name))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)

			pass(ctx, newReconciler(cached, newClock()), name)

			Expect(getIncident(ctx, name).Spec.Incidents).To(
				ConsistOf(validatedFailure(other, name), resolved(validatedFailure(selected, name))))
		},
		Entry("NodeFailed before DeviceFailed", v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeDeviceFailed),
		Entry("NodeDegraded before DeviceFailed", v1alpha1.IncidentTypeNodeDegraded,
			v1alpha1.IncidentTypeDeviceFailed),
		Entry("DeviceFailed before DeviceDegraded", v1alpha1.IncidentTypeDeviceFailed,
			v1alpha1.IncidentTypeDeviceDegraded),
	)

	DescribeTable("writes nothing when the selected entry has no open impact with validation tests",
		func(ctx SpecContext, entries func(node string) []v1alpha1.IncidentEntry) {
			name := uniqueName("nothing")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, entries(name)...)
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			before := getIncident(ctx, name).Spec
			var counted writes

			settle(ctx, newReconciler(countWrites(cached, &counted), newClock()), name)

			Expect(counted.resolves.Load()).To(BeZero())
			Expect(getIncident(ctx, name).Spec).To(Equal(before))
		},
		Entry("its open impacts have no validation tests, and an entry after it has one",
			func(node string) []v1alpha1.IncidentEntry {
				return []v1alpha1.IncidentEntry{
					nodeEntry(v1alpha1.IncidentTypeNodeFailed, node, nodeImpact(thermal),
						resolvedImpact(withTests(nodeImpact(kernelPanic)))),
					deviceEntry(v1alpha1.IncidentTypeDeviceFailed, withTests(gpuImpact("GPU-0", xidError))),
				}
			}),
		Entry("each impact of each entry is resolved", func(node string) []v1alpha1.IncidentEntry {
			return []v1alpha1.IncidentEntry{
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, node, resolvedImpact(withTests(nodeImpact(kernelPanic)))),
				deviceEntry(v1alpha1.IncidentTypeDeviceFailed, resolvedImpact(withTests(gpuImpact("GPU-0", xidError)))),
			}
		}),
	)

	DescribeTable("writes nothing to an open fault with validation tests when a precondition is not met",
		func(ctx SpecContext, prepare func(ctx context.Context, name string)) {
			name := uniqueName("precondition")
			node := createNode(ctx, name)
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
				withTests(gpuImpact("GPU-0", xidError))))
			prepare(ctx, name)
			var counted writes

			settle(ctx, newReconciler(countWrites(cached, &counted), newClock()), name)

			Expect(counted.resolves.Load()).To(BeZero())
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, gpuImpact("GPU-0", xidError))).
				To(HaveField("Resolved", BeFalse()))
		},
		Entry("a deleted Incident that a finalizer keeps, with Remediated Succeeded at its generation",
			func(ctx context.Context, name string) {
				markDeleted(ctx, name)
				recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			}),
		Entry("a paused Incident, with Remediated Succeeded at its generation", func(ctx context.Context, name string) {
			setPaused(ctx, name, true)
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
		}),
		Entry("an Incident whose remediation is in progress", func(ctx context.Context, name string) {
			recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
		}),
		Entry("an Incident with Remediated Succeeded at an older generation, before a new report of the agent",
			func(ctx context.Context, name string) {
				recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
				Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed,
					withTests(gpuImpact("GPU-1", xidError))))).To(Succeed())
				incident := getIncident(ctx, name)
				Expect(meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)).
					To(HaveField("ObservedGeneration", BeNumerically("<", incident.Generation)))
			}),
	)
})

var _ = Describe("The apply of the resolve", func() {
	It("does not write over a newer version, such as a new report of the fault between the read and the apply",
		func(ctx SpecContext) {
			name := uniqueName("newer")
			node := createNode(ctx, name)
			fault := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			again := withTests(gpuImpact("GPU-0", xidError))
			again.ValidationTests = []string{ncclTest}
			c := interceptor.NewClient(cached, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch,
				obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
				Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, again))).To(Succeed(),
					"the agent reports the fault again before the apply")

				return c.Apply(ctx, obj, opts...)
			}})
			synced(ctx, informers, name)

			_, err := newReconciler(c, newClock()).Reconcile(ctx, requestOf(name))

			Expect(apierrors.IsConflict(err)).To(BeTrue(), "the API server refuses the apply of the older version: %v",
				err)
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(again),
				"the fault stays open, with the tests of the new report")
			Expect(ownedFields(getIncident(ctx, name))).To(BeEmpty())

			var counted writes
			settle(ctx, newReconciler(countWrites(cached, &counted), newClock()), name)
			Expect(counted.resolves.Load()).To(BeZero(), "Remediated is at an older generation now")
		})

	It("lets the agent open the fault again with force, and resolves it again after the next validation",
		func(ctx SpecContext) {
			name := uniqueName("reopen")
			node := createNode(ctx, name)
			fault := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			var counted writes
			r := newReconciler(countWrites(cached, &counted), newClock())
			settle(ctx, r, name)
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(resolvedImpact(fault)))

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))).To(Succeed())

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(fault))
			Expect(ownedFields(getIncident(ctx, name))).NotTo(ContainElement(
				resolvedField(v1alpha1.IncidentTypeDeviceFailed, fault)), "the force of the agent takes resolved")
			settle(ctx, r, name)
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(fault),
				"Remediated is at an older generation")

			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			settle(ctx, r, name)

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(resolvedImpact(fault)))
			Expect(counted.resolves.Load()).To(BeEquivalentTo(2))
		})

	It("keeps resolved on the NodeFailed impact of a pass when a later pass resolves the DeviceFailed impact",
		func(ctx SpecContext) {
			name := uniqueName("next-entry")
			node := createNode(ctx, name)
			nodeFault := withTests(nodeImpact(kernelPanic))
			device := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, device),
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, nodeFault))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			r := newReconciler(cached, newClock())
			settle(ctx, r, name)
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, nodeFault)).To(Equal(resolvedImpact(nodeFault)))

			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			settle(ctx, r, name)

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, device)).To(Equal(resolvedImpact(device)))
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, nodeFault)).To(Equal(resolvedImpact(nodeFault)))
		})
})
