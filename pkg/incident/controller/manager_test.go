package controller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The incident controller in a manager, with the rules of the chart", func() {
	It("resolves the unresolved impacts with validation tests of the selected entry, deletes the Incident of the "+
		"unquarantinednode, and keeps the Incident of a node with an unresolved impact",
		func(ctx SpecContext) {
			name := uniqueName("resolve")
			node := createNode(ctx, name)
			validated := withTests(nodeImpact(kernelPanic))
			untested := nodeImpact(thermal)
			ended := resolvedImpact(withTests(nodeImpact(pcieDown)))
			device := withTests(gpuImpact("GPU-0", xidError))
			deviceFailed := deviceEntry(incidentv1alpha1.IncidentTypeDeviceFailed, device)
			nodeFailed := nodeEntry(incidentv1alpha1.IncidentTypeNodeFailed, name, validated, untested, ended)
			createIncident(ctx, name, node.UID, deviceFailed, nodeFailed)
			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			before := getIncident(ctx, name)
			want := before.Spec.DeepCopy()
			want.Incidents[1].Impact[0].Resolved = true

			unresolved := uniqueName("unresolved")
			createIncident(ctx, unresolved, createNode(ctx, unresolved).UID, unresolvedNodeEntry(unresolved))

			var counted writes

			startManager(ctx, &counted)

			Eventually(func() incidentv1alpha1.IncidentSpec { return getIncident(ctx, name).Spec }).Should(
				Equal(*want),
				"only the impact with validation tests of the selected entry changes, and only resolved",
			)

			after := getIncident(ctx, name)
			Expect(after.Generation).To(Equal(before.Generation + 1))
			owned := ownedFields(after)
			Expect(owned).To(
				ContainElements(
					resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, validated),
					resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, ended),
				),
				"the apply sends each resolved impact with validation tests again, with the same value",
			)
			Expect(owned).NotTo(ContainElement(BeElementOf(
				resolvedField(incidentv1alpha1.IncidentTypeNodeFailed, untested),
				resolvedField(incidentv1alpha1.IncidentTypeDeviceFailed, device),
			)))
			Expect(owned).To(
				HaveEach(MatchRegexp(`\.(type|entity|reason|agent|resolved)$`)),
				"the resolve owns the keys and resolved only",
			)
			Consistently(counted.resolves.Load).Should(
				BeEquivalentTo(1),
				"Remediated is not at the new generation, so no other reconcile resolves",
			)

			setEntries(ctx, name, resolved(deviceFailed), resolved(nodeFailed))
			recordQuarantine(ctx, name, incidentv1alpha1.ReasonUnquarantined)
			Eventually(func() bool { return gone(ctx, name) }).Should(BeTrue(), "the Incident of the unquarantined node")

			Expect(gone(ctx, unresolved)).To(BeFalse(), "the Incident of the node with an unresolved impact")
		})
})
