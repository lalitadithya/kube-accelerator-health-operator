package incidentcontroller

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("A pass of the controller", func() {
	It("resolves the open impacts with autoResolveOnValidation of the selected entry, with the rules of the chart",
		func(ctx SpecContext) {
			name := uniqueName("resolve")
			validated := withTests(nodeImpact(kernelPanic))
			untested := nodeImpact(thermal)
			ended := resolvedImpact(withTests(nodeImpact(pcieDown)))
			device := withTests(gpuImpact("GPU-0", xidError))
			createIncident(ctx, name, deviceEntry(v1alpha1.IncidentTypeDeviceFailed, device),
				nodeEntry(v1alpha1.IncidentTypeNodeFailed, name, validated, untested, ended))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			before := getIncident(ctx, name)
			want := before.Spec.DeepCopy()
			want.Incidents[1].Impact[0].Resolved = true
			p := &passes{}

			startController(ctx, configWithChartRules(ctx), p)

			Eventually(func() v1alpha1.IncidentSpec { return getIncident(ctx, name).Spec }).Should(Equal(*want),
				"only the impact with autoResolveOnValidation of the selected entry changes, and only resolved")
			after := getIncident(ctx, name)
			Expect(after.Generation).To(Equal(before.Generation + 1))
			owned := ownedFields(after)
			Expect(owned).To(ContainElements(resolvedField(v1alpha1.IncidentTypeNodeFailed, validated),
				resolvedField(v1alpha1.IncidentTypeNodeFailed, ended)),
				"the apply sends each resolved impact with autoResolveOnValidation again, with the same value")
			Expect(owned).NotTo(ContainElement(BeElementOf(resolvedField(v1alpha1.IncidentTypeNodeFailed, untested),
				resolvedField(v1alpha1.IncidentTypeDeviceFailed, device))))
			Expect(owned).To(HaveEach(MatchRegexp(`\.(type|entity|reason|resolved)$`)),
				"the controller owns the keys and resolved only")
			Consistently(p.applies.Load).Should(BeEquivalentTo(1),
				"Remediated is not at the new generation, so no other pass writes")
		})

	DescribeTable("selects the entry in the precedence order of the types, not in the order of the list",
		func(ctx SpecContext, selected, other v1alpha1.IncidentType) {
			name := uniqueName("select")
			createIncident(ctx, name, validatedFailure(other, name), validatedFailure(selected, name))
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)

			startController(ctx, env.Config, &passes{})

			Eventually(func() []v1alpha1.IncidentEntry { return getIncident(ctx, name).Spec.Incidents }).Should(
				ConsistOf(validatedFailure(other, name), resolvedEntry(validatedFailure(selected, name))))
		},
		Entry("NodeFailed before DeviceFailed", v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeDeviceFailed),
		Entry("NodeFailed before NodeDegraded", v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded),
		Entry("NodeDegraded before DeviceFailed", v1alpha1.IncidentTypeNodeDegraded,
			v1alpha1.IncidentTypeDeviceFailed),
		Entry("DeviceFailed before DeviceDegraded", v1alpha1.IncidentTypeDeviceFailed,
			v1alpha1.IncidentTypeDeviceDegraded),
	)

	DescribeTable("writes nothing when the selected entry has no open impact with autoResolveOnValidation",
		func(ctx SpecContext, entries func(node string) []v1alpha1.IncidentEntry) {
			name := uniqueName("nothing")
			createIncident(ctx, name, entries(name)...)
			recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			p := &passes{}

			startController(ctx, env.Config, p)

			writesNothing(ctx, p, name)
			Expect(p.applies.Load()).To(BeZero())
		},
		Entry("its open impacts have no autoResolveOnValidation, and an entry after it has one",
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
})
