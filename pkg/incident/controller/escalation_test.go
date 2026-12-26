package controller

import (
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The escalation of a pass", func() {
	DescribeTable("copies the impact of an Escalation request to the node entry of the same severity, with its "+
		"entity, reason and tests, the agent of the controller and the ladder with no device step, before the "+
		"conditions of the Node, whose condition names the node",
		func(ctx SpecContext, source, copied incidentv1alpha1.IncidentType) {
			name := uniqueName("copy")
			node := createNode(ctx, name)
			impact := withTests(widerLadder("GPU-0", xidError))
			createIncident(ctx, name, node.UID, deviceEntry(source, impact), nodeEntry(copied, name))
			recordRequests(ctx, name, incidentv1alpha1.ReasonInProgress, escalation(source, impact))

			var counted writes

			reconciler := newReconciler(countWrites(cached, &counted), newClock())

			pass(ctx, reconciler, name)

			Expect(counted.copies.Load()).To(BeEquivalentTo(1))
			Expect(counted.finalizers.Load() + counted.nodes.Load()).To(BeZero())
			Expect(impactOf(ctx, name, copied, copyOf(impact))).To(Equal(copyOf(impact)))

			settle(ctx, reconciler, name)

			Expect(conditionOf(ctx, name, copied)).To(And(
				HaveField("Status", corev1.ConditionTrue),
				HaveField("Message", fmt.Sprintf("Node %s: %s (recovery: %s)", name, xidError, reboot)),
			))
			Expect(counted.copies.Load()).To(BeEquivalentTo(1), "the copy is in sync")
		},
		Entry(
			"DeviceFailed to NodeFailed",
			incidentv1alpha1.IncidentTypeDeviceFailed,
			incidentv1alpha1.IncidentTypeNodeFailed,
		),
		Entry(
			"DeviceDegraded to NodeDegraded",
			incidentv1alpha1.IncidentTypeDeviceDegraded,
			incidentv1alpha1.IncidentTypeNodeDegraded,
		),
	)

	It("resolves the copy when its source resolves, keeps it resolved when the source opens again, and opens it at "+
		"the escalation of the repeated failure with the count and the tests of the source",
		func(ctx SpecContext) {
			name := uniqueName("sync")
			node := createNode(ctx, name)
			impact := widerLadder("GPU-0", xidError)
			createIncident(
				ctx,
				name,
				node.UID,
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, impact),
				nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name),
			)
			request := escalation(incidentv1alpha1.IncidentTypeDeviceFailed, impact)
			recordRequests(ctx, name, incidentv1alpha1.ReasonInProgress, request)

			reconciler := newReconciler(cached, newClock())
			settle(ctx, reconciler, name)

			Expect(report(ctx, name, deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, resolvedImpact(impact)))).
				To(Succeed())
			settle(ctx, reconciler, name)

			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact))).
				To(Equal(resolvedImpact(copyOf(impact))))

			By("the source opens again with other tests, and the request of the earlier failure stays")
			repeated := withTests(impact)
			repeated.ReopenCount = 1
			Expect(report(ctx, name, deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, repeated))).To(Succeed())
			settle(ctx, reconciler, name)

			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact))).To(
				Equal(resolvedImpact(copyOf(impact))),
				"the copy waits for the escalation of the repeated failure",
			)

			By("the remediation escalates the repeated failure")
			recordRequests(
				ctx,
				name,
				incidentv1alpha1.ReasonInProgress,
				escalation(incidentv1alpha1.IncidentTypeDeviceFailed, repeated),
			)
			settle(ctx, reconciler, name)

			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact))).To(Equal(copyOf(repeated)))
		})

	It("keeps one copy of two sources with the same entity and reason, open while one of them is open",
		func(ctx SpecContext) {
			name := uniqueName("sources")
			node := createNode(ctx, name)
			first := widerLadder("GPU-0", xidError)
			second := widerLadder("GPU-0", xidError)
			second.Agent = "monitors/dcgm-monitor"
			createIncident(
				ctx,
				name,
				node.UID,
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, first, second),
				nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name),
			)
			recordRequests(
				ctx,
				name,
				incidentv1alpha1.ReasonInProgress,
				escalation(incidentv1alpha1.IncidentTypeDeviceFailed, first),
				escalation(incidentv1alpha1.IncidentTypeDeviceFailed, second),
			)

			reconciler := newReconciler(cached, newClock())
			settle(ctx, reconciler, name)

			Expect(report(ctx, name, deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, resolvedImpact(first)))).
				To(Succeed())
			settle(ctx, reconciler, name)

			Expect(getIncident(ctx, name).Spec.Incidents).To(ContainElement(And(
				HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
				HaveField("Impact", Equal([]incidentv1alpha1.Impact{copyOf(first)})),
			)))

			Expect(report(ctx, name, deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, resolvedImpact(second)))).
				To(Succeed())
			settle(ctx, reconciler, name)

			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(first))).
				To(Equal(resolvedImpact(copyOf(first))))
		})

	It("resolves the sources of an open copy with validation tests after the validation of the node plan, then the "+
		"copy in the next pass, and writes no more",
		func(ctx SpecContext) {
			name := uniqueName("tested")
			node := createNode(ctx, name)
			impact := withTests(widerLadder("GPU-0", xidError))
			createIncident(
				ctx,
				name,
				node.UID,
				deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, impact),
				nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name),
			)
			request := escalation(incidentv1alpha1.IncidentTypeDeviceFailed, impact)
			recordRequests(ctx, name, incidentv1alpha1.ReasonInProgress, request)

			var counted writes

			reconciler := newReconciler(countWrites(cached, &counted), newClock())
			settle(ctx, reconciler, name)
			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact))).To(Equal(copyOf(impact)))

			recordRequests(ctx, name, incidentv1alpha1.ReasonSucceeded, request)
			settle(ctx, reconciler, name)

			incident := getIncident(ctx, name)
			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeDeviceFailed, impact)).To(Equal(resolvedImpact(impact)))
			Expect(impactOf(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact))).
				To(Equal(resolvedImpact(copyOf(impact))))
			Expect(ownedFields(incident)).To(
				And(
					ContainElement(resolvedField(incidentv1alpha1.IncidentTypeDeviceFailed, impact)),
					Not(ContainElement(resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, copyOf(impact)))),
				),
				"the resolve writes the source, and the copy follows in the escalation case",
			)
			Expect(counted.resolves.Load()).To(BeEquivalentTo(1))
			Expect(counted.copies.Load()).To(BeEquivalentTo(2))

			pass(ctx, reconciler, name)
			Expect(getIncident(ctx, name).Generation).To(Equal(incident.Generation), "no resolve and reopen loop")
		})

	It("copies each impact of an Incident at the cap of impacts: the copies do not count", func(ctx SpecContext) {
		name := uniqueName("cap")
		node := createNode(ctx, name)

		var (
			impacts  []incidentv1alpha1.Impact
			copies   []incidentv1alpha1.Impact
			requests []incidentv1alpha1.StageRequest
		)

		for gpuNumber := range incidentv1alpha1.MaxEntities {
			impact := widerLadder(fmt.Sprintf("GPU-%d", gpuNumber), xidError)
			impacts = append(impacts, impact)
			copies = append(copies, copyOf(impact))
			requests = append(requests, escalation(incidentv1alpha1.IncidentTypeDeviceFailed, impact))
		}

		createIncident(
			ctx,
			name,
			node.UID,
			deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, impacts...),
			nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name),
		)
		recordRequests(ctx, name, incidentv1alpha1.ReasonInProgress, requests...)

		settle(ctx, newReconciler(cached, newClock()), name)

		Expect(getIncident(ctx, name).Spec.Incidents).To(ContainElement(And(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Impact", Equal(copies)),
		)))
	})
})
