package incidentcontroller

import (
	"context"
	"sync"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The apply of a pass", func() {
	It("does not write over a newer version, such as a new report of the fault between the read and the apply",
		func(ctx SpecContext) {
			name := uniqueName("newer")
			fault := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			again := withTests(gpuImpact("GPU-0", xidError))
			again.RecoveryLadder = append(again.RecoveryLadder, v1alpha1.RecoveryStep{Scope: v1alpha1.ScopeNode,
				Action: restart})
			var once sync.Once
			reported := make(chan error, 1)
			p := &passes{beforeApply: func(ctx context.Context) {
				once.Do(func() {
					reported <- report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, again))
				})
			}}

			startController(ctx, env.Config, p)

			Eventually(reported).Should(Receive(Succeed()), "the agent reports the fault again before the apply")
			writesNothing(ctx, p, name)
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(again),
				"the fault stays open, with the ladder of the new report")
			Expect(p.failed()).To(And(HaveLen(int(p.applies.Load())), HaveEach(Satisfy(apierrors.IsConflict))),
				"the API server refuses each apply of the older version")
			Expect(ownedFields(getIncident(ctx, name))).To(BeEmpty())
		})

	It("lets the agent open the fault again with force, and resolves it again after the next validation",
		func(ctx SpecContext) {
			name := uniqueName("reopen")
			fault := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			p := &passes{}
			startController(ctx, env.Config, p)
			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)
			}).Should(Equal(resolvedImpact(fault)))

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))).To(Succeed())

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(fault))
			Expect(ownedFields(getIncident(ctx, name))).NotTo(ContainElement(
				resolvedField(v1alpha1.IncidentTypeDeviceFailed, fault)), "the force of the agent takes resolved")
			writesNothing(ctx, p, name)

			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)

			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)
			}).Should(Equal(resolvedImpact(fault)), failures(p))
			Expect(p.applies.Load()).To(BeEquivalentTo(2))
		})

	It("keeps resolved on the NodeFailed impact of a pass when a later pass resolves the DeviceFailed impact",
		func(ctx SpecContext) {
			name := uniqueName("next-entry")
			node := withTests(nodeImpact(kernelPanic))
			device := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, device),
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, node))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			p := &passes{}
			startController(ctx, env.Config, p)
			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, node)
			}).Should(Equal(resolvedImpact(node)))

			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)

			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, device)
			}).Should(Equal(resolvedImpact(device)), failures(p))
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, node)).To(Equal(resolvedImpact(node)))
		})

	It("keeps resolved on the impact of a pass when a later pass resolves a new fault of another agent",
		func(ctx SpecContext) {
			name := uniqueName("new-fault")
			first := withTests(gpuImpact("GPU-0", xidError))
			later := withTests(gpuImpact("GPU-1", eccError))
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, first))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			p := &passes{}
			startController(ctx, env.Config, p)
			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, first)
			}).Should(Equal(resolvedImpact(first)))

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, later))).To(Succeed())
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)

			Eventually(func() v1alpha1.Impact {
				return impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, later)
			}).Should(Equal(resolvedImpact(later)), failures(p))
			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, first)).To(Equal(resolvedImpact(first)))
		})
})
