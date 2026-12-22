package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The escalation of a pass", func() {
	DescribeTable("copies the impact of an Escalation request to the node entry of the same severity, with its "+
		"entity, reason and tests, the agent of the controller and the ladder with no device step, before the "+
		"conditions of the Node, whose condition names the node",
		func(ctx SpecContext, source, copied v1alpha1.IncidentType) {
			name := uniqueName("copy")
			node := createNode(ctx, name)
			fault := withTests(widerLadder("GPU-0", xidError))
			createIncident(ctx, name, node.UID, deviceEntry(source, fault), nodeEntry(copied, name))
			recordRequests(ctx, name, v1alpha1.ReasonInProgress, escalation(source, fault))
			var counted writes
			r := newReconciler(countWrites(cached, &counted), newClock())

			pass(ctx, r, name)

			Expect(counted.copies.Load()).To(BeEquivalentTo(1))
			Expect(counted.finalizers.Load() + counted.nodes.Load()).To(BeZero())
			Expect(impactOf(ctx, name, copied, copyOf(fault))).To(Equal(copyOf(fault)))

			settle(ctx, r, name)

			Expect(conditionOf(ctx, name, copied)).To(And(HaveField("Status", corev1.ConditionTrue),
				HaveField("Message", fmt.Sprintf("Node %s: %s (recovery: %s)", name, xidError, reboot))))
			Expect(counted.copies.Load()).To(BeEquivalentTo(1), "the copy is in sync")
		},
		Entry("DeviceFailed to NodeFailed", v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeNodeFailed),
		Entry("DeviceDegraded to NodeDegraded", v1alpha1.IncidentTypeDeviceDegraded,
			v1alpha1.IncidentTypeNodeDegraded),
	)

	It("resolves the copy when its source resolves, and opens it again when its source opens again",
		func(ctx SpecContext) {
			name := uniqueName("sync")
			node := createNode(ctx, name)
			fault := widerLadder("GPU-0", xidError)
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault),
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name))
			recordRequests(ctx, name, v1alpha1.ReasonInProgress, escalation(v1alpha1.IncidentTypeDeviceFailed, fault))
			r := newReconciler(cached, newClock())
			settle(ctx, r, name)

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, resolvedImpact(fault)))).
				To(Succeed())
			settle(ctx, r, name)

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, copyOf(fault))).
				To(Equal(resolvedImpact(copyOf(fault))))

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault))).To(Succeed())
			settle(ctx, r, name)

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, copyOf(fault))).To(Equal(copyOf(fault)))
		})

	It("keeps one copy of two sources with the same entity and reason, open while one of them is open",
		func(ctx SpecContext) {
			name := uniqueName("sources")
			node := createNode(ctx, name)
			first := widerLadder("GPU-0", xidError)
			second := widerLadder("GPU-0", xidError)
			second.Agent = "monitors/dcgm-monitor"
			createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, first, second),
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name))
			recordRequests(ctx, name, v1alpha1.ReasonInProgress, escalation(v1alpha1.IncidentTypeDeviceFailed, first),
				escalation(v1alpha1.IncidentTypeDeviceFailed, second))
			r := newReconciler(cached, newClock())
			settle(ctx, r, name)

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, resolvedImpact(first)))).
				To(Succeed())
			settle(ctx, r, name)

			Expect(getIncident(ctx, name).Spec.Incidents).To(ContainElement(And(
				HaveField("Type", v1alpha1.IncidentTypeNodeFailed), HaveField("Impact", Equal([]v1alpha1.Impact{
					copyOf(first)})))))

			Expect(report(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, resolvedImpact(second)))).
				To(Succeed())
			settle(ctx, r, name)

			Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, copyOf(first))).
				To(Equal(resolvedImpact(copyOf(first))))
		})

	It("resolves the sources of an open copy with validation tests after the validation of the node plan, then the "+
		"copy in the next pass, and writes no more", func(ctx SpecContext) {
		name := uniqueName("tested")
		node := createNode(ctx, name)
		fault := withTests(widerLadder("GPU-0", xidError))
		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, fault),
			nodeEntry(v1alpha1.IncidentTypeNodeFailed, name))
		recordRequests(ctx, name, v1alpha1.ReasonInProgress, escalation(v1alpha1.IncidentTypeDeviceFailed, fault))
		var counted writes
		r := newReconciler(countWrites(cached, &counted), newClock())
		settle(ctx, r, name)
		Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, copyOf(fault))).To(Equal(copyOf(fault)))

		recordRequests(ctx, name, v1alpha1.ReasonSucceeded, escalation(v1alpha1.IncidentTypeDeviceFailed, fault))
		settle(ctx, r, name)

		incident := getIncident(ctx, name)
		Expect(impactOf(ctx, name, v1alpha1.IncidentTypeDeviceFailed, fault)).To(Equal(resolvedImpact(fault)))
		Expect(impactOf(ctx, name, v1alpha1.IncidentTypeNodeFailed, copyOf(fault))).
			To(Equal(resolvedImpact(copyOf(fault))))
		Expect(ownedFields(incident)).To(And(
			ContainElement(resolvedField(v1alpha1.IncidentTypeDeviceFailed, fault)),
			Not(ContainElement(resolvedField(v1alpha1.IncidentTypeNodeFailed, copyOf(fault))))),
			"the resolve writes the source, and the copy follows in the escalation case")
		Expect(counted.resolves.Load()).To(BeEquivalentTo(1))
		Expect(counted.copies.Load()).To(BeEquivalentTo(2))

		pass(ctx, r, name)
		Expect(getIncident(ctx, name).Generation).To(Equal(incident.Generation), "no resolve and reopen loop")
	})

	It("copies each impact of an Incident at the cap of impacts: the copies do not count", func(ctx SpecContext) {
		name := uniqueName("cap")
		node := createNode(ctx, name)
		var (
			faults, copies []v1alpha1.Impact
			requests       []v1alpha1.StageRequest
		)

		for i := range v1alpha1.MaxEntities {
			fault := widerLadder(fmt.Sprintf("GPU-%d", i), xidError)
			faults = append(faults, fault)
			copies = append(copies, copyOf(fault))
			requests = append(requests, escalation(v1alpha1.IncidentTypeDeviceFailed, fault))
		}

		createIncident(ctx, name, node.UID, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, faults...),
			nodeEntry(v1alpha1.IncidentTypeNodeFailed, name))
		recordRequests(ctx, name, v1alpha1.ReasonInProgress, requests...)

		settle(ctx, newReconciler(cached, newClock()), name)

		Expect(getIncident(ctx, name).Spec.Incidents).To(ContainElement(And(
			HaveField("Type", v1alpha1.IncidentTypeNodeFailed), HaveField("Impact", Equal(copies)))))
	})
})
