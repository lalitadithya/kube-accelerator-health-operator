package service

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// resolveAsController applies resolved: true to the impact of the reporter as the incident controller does.
func resolveAsController(ctx context.Context, name string, entryType v1alpha1.IncidentType, entity, reason string) {
	GinkgoHelper()

	_, err := kubeclient.ApplySpec(ctx, env.Client, getIncident(ctx, name), &v1alpha1.IncidentSpec{
		Incidents: []v1alpha1.IncidentEntry{{Type: entryType,
			Impact: []v1alpha1.Impact{{Entity: entity, Reason: reason, Agent: reporter, Resolved: true}}}},
	}, incidentcontroller.Name, true)
	Expect(err).NotTo(HaveOccurred())
}

// controllerAgent is the agent of the copies of the incident controller: namespace/name of its service account.
const controllerAgent = "kube-accelerator-health-operator/incident-controller"

// copyAsController applies a copy of the impact of the reporter on each GPU to NodeFailed, as the controller does.
func copyAsController(ctx context.Context, name, reason string, gpus ...string) {
	GinkgoHelper()

	copies := make([]v1alpha1.Impact, 0, len(gpus))
	for _, gpu := range gpus {
		copies = append(copies, v1alpha1.Impact{Entity: "gpu/" + gpu, Reason: reason, Agent: controllerAgent,
			RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}})
	}

	_, err := kubeclient.ApplySpec(ctx, env.Client, getIncident(ctx, name), &v1alpha1.IncidentSpec{
		Incidents: []v1alpha1.IncidentEntry{{Type: v1alpha1.IncidentTypeNodeFailed, Impact: copies}},
	}, "escalation", true)
	Expect(err).NotTo(HaveOccurred())
}

var _ = Describe("The forward merge of a call", func() {
	It("keeps the copies of the incident controller out of the cap of impacts, and out of a RESOLVED of the agent",
		func(ctx SpecContext) {
			name := uniqueName("copies")
			createNode(ctx, name)
			cleanupIncident(name)
			gpus := []string{"gpu-0", "gpu-1", "gpu-2", "gpu-3", "gpu-4", "gpu-5", "gpu-6", "gpu-7"}

			service, err := NewIncidentService(ctx, env.Client, env.Client, false, nil,
				WithIncidentController(controllerAgent))
			Expect(err).NotTo(HaveOccurred())
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", gpus...))).To(Succeed())
			copyAsController(ctx, name, "GpuXidError", gpus...)

			Expect(report(ctx, service, name, resolved(deviceFailure("GpuXidError", "gpu-0")))).To(Succeed())

			stored := getIncident(ctx, name)
			Expect(failureOfType(stored, v1alpha1.IncidentTypeDeviceFailed).Impact).To(ContainElement(
				beImpact("gpu/gpu-0", "GpuXidError", true, "COMPONENT_RESET")))
			Expect(failureOfType(stored, v1alpha1.IncidentTypeNodeFailed).Impact).To(And(HaveLen(len(gpus)),
				HaveEach(And(HaveField("Agent", controllerAgent), HaveField("Resolved", BeFalse())))))
		})

	It("opens a resolved impact again for a report of its fault: resolved is false again, and no impact is added",
		func(ctx SpecContext) {
			name := uniqueName("reopen")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "DeviceFellOffBus", true, "REBOOT"))))

			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "DeviceFellOffBus", false, "REBOOT"))))
		})

	DescribeTable("refuses with InvalidArgument the whole call that gives a stored impact another ladder, and writes "+
		"nothing",
		func(ctx SpecContext, ended bool) {
			name := uniqueName("new-ladder")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			if ended {
				Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			}

			version := getIncident(ctx, name).ResourceVersion

			replace := failure(name, "DeviceFellOffBus")
			replace.RemediationLadder = []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE,
				SuggestedAction: "REPLACE_VM"}}

			err := report(ctx, service, name, failure(name, "NvLinkDown"), replace)
			Expect(err).To(beStatus(codes.InvalidArgument, ErrLadderChanged.Error()))
			Expect(status.Convert(err).Message()).To(ContainSubstring(fmt.Sprintf("the impact %q of Node %s",
				"DeviceFellOffBus", name)))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		},
		Entry("an open impact", false),
		Entry("a resolved impact", true),
	)

	DescribeTable("resolves the impact of a device entry only for the device of the RESOLVED incident",
		func(ctx SpecContext, call []*incidentv1.Incident) {
			name := uniqueName("device-entry")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", "GPU-0", "GPU-1"))).To(Succeed())
			Expect(report(ctx, service, name, call...)).To(Succeed())

			Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact",
				ConsistOf(beImpact("gpu/GPU-0", "GpuXidError", true, "COMPONENT_RESET"),
					beImpact("gpu/GPU-1", "GpuXidError", false, "COMPONENT_RESET"))))
		},
		Entry("a call with only the RESOLVED incident",
			[]*incidentv1.Incident{resolved(deviceFailure("GpuXidError", "GPU-0"))}),
		Entry("a call that has the reason open on another device", []*incidentv1.Incident{
			deviceFailure("GpuXidError", "GPU-1"), resolved(deviceFailure("GpuXidError", "GPU-0"))}),
	)

	DescribeTable("keeps a node-entry impact open while a CRITICAL or WARNING incident of the call has its reason",
		func(ctx SpecContext, call []*incidentv1.Incident) {
			name := uniqueName("one-call")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())
			Expect(report(ctx, service, name, call...)).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "GpuFellOffBus", false, "REBOOT"))))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
		},
		Entry("the RESOLVED incident first, then a CRITICAL one",
			[]*incidentv1.Incident{resolved(gpuRebootFailure("GPU-0")), gpuRebootFailure("GPU-1")}),
		Entry("a CRITICAL incident first, then the RESOLVED one",
			[]*incidentv1.Incident{gpuRebootFailure("GPU-1"), resolved(gpuRebootFailure("GPU-0"))}),
	)

	It("resolves the impact of a node entry when no CRITICAL or WARNING incident of the call has its reason: a "+
		"RESOLVED incident, and a CRITICAL incident of another reason", func(ctx SpecContext) {
		name := uniqueName("all-resolved")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(false)
		Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())
		Expect(report(ctx, service, name, resolved(gpuRebootFailure("GPU-0")),
			deviceFailure("GpuXidError", "GPU-1"))).To(Succeed())

		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
			ContainElement(beImpact("", "GpuFellOffBus", true, "REBOOT"))))
	})

	DescribeTable("resolves only the fault of the RESOLVED when the node and a device have open faults of one reason",
		func(ctx SpecContext, end func(node string) *incidentv1.Incident, nodeResolved, deviceResolved bool) {
			name := uniqueName("one-reason")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", "GPU-0"))).To(Succeed())
			Expect(report(ctx, service, name, end(name))).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "GpuXidError", nodeResolved, "REBOOT"))))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("gpu/GPU-0", "GpuXidError", deviceResolved, "COMPONENT_RESET"))))
		},
		Entry("a RESOLVED of the device: the fault of the node stays open", func(string) *incidentv1.Incident {
			return resolved(deviceFailure("GpuXidError", "GPU-0"))
		}, false, true),
		Entry("a RESOLVED of the node: the fault of the device stays open", func(node string) *incidentv1.Incident {
			return recovery(node, "GpuXidError")
		}, true, false),
	)

	It("resolves the node-entry impact of a device fault whose first step is on the node for a RESOLVED of the device",
		func(ctx SpecContext) {
			name := uniqueName("node-step")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0"))).To(Succeed())
			Expect(report(ctx, service, name, resolved(gpuRebootFailure("GPU-0")))).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "GpuFellOffBus", true, "REBOOT"))))
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
		})

	It("keeps the impacts of the agent that a call does not name, open or resolved, as they are",
		func(ctx SpecContext) {
			name := uniqueName("backfill")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"),
				withTests(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())

			after := getIncident(ctx, name)
			Expect(failureOfType(after, v1alpha1.IncidentTypeDeviceFailed).Impact).
				To(Equal(failureOfType(before, v1alpha1.IncidentTypeDeviceFailed).Impact))
			Expect(failureOfType(after, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", HaveExactElements(
				Equal(failureOfType(before, v1alpha1.IncidentTypeNodeFailed).Impact[0]),
				beImpact("", "NvLinkDown", false, "REBOOT"))))
		})

	It("keeps the impacts of another agent, and makes each agent the manager of its own impacts",
		func(ctx SpecContext) {
			name := uniqueName("two-agents")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(reportAs(ctx, service, reporter, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(reportAs(ctx, service, otherAgent, name, failure(name, "GpuXidError"))).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", ConsistOf(
				And(HaveField("Reason", "GpuXidError"), HaveField("Agent", reporter), HaveField("Resolved", false)),
				And(HaveField("Reason", "GpuXidError"), HaveField("Agent", otherAgent),
					HaveField("Resolved", false)))))

			mine := service.fieldManager(reporter, v1alpha1.IncidentTypeNodeFailed, "")
			other := service.fieldManager(otherAgent, v1alpha1.IncidentTypeNodeFailed, "")
			Expect(appliedFields(incident, mine)).To(And(ContainSubstring(reporter), Not(ContainSubstring(otherAgent))))
			Expect(appliedFields(incident, other)).To(And(ContainSubstring(otherAgent), Not(ContainSubstring(reporter))))
		})

	It("refuses with Unavailable a RESOLVED for an open impact with validation tests, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("auto-end")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(true)
			Expect(report(ctx, service, name, withTests(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			end := resolved(deviceFailure("GpuXidError", "GPU-0"))
			Expect(report(ctx, service, name, end, failure(name, "NvLinkDown"))).To(beStatus(
				codes.Unavailable, "has validation tests, so their pass resolves it, not a RESOLVED report"))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
			expectReport(ctx, name, end)
		})

	It("accepts a RESOLVED for an impact with validation tests after the validation resolved it, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("auto-ended")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, withTests(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			resolveAsController(ctx, name, v1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0", "GpuXidError")
			version := getIncident(ctx, name).ResourceVersion

			Expect(report(ctx, service, name, resolved(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		})

	It("opens an impact in each entry for a reason that an agent reports at two severities", func(ctx SpecContext) {
		name := uniqueName("two-severities")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(false)
		Expect(report(ctx, service, name, deviceFailure("GpuEccError", "GPU-0"))).To(Succeed())
		Expect(report(ctx, service, name, warning(deviceFailure("GpuEccError", "GPU-0")))).To(Succeed())

		incident := getIncident(ctx, name)
		Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact",
			HaveExactElements(beImpact("gpu/GPU-0", "GpuEccError", false, "COMPONENT_RESET"))))
		Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact",
			HaveExactElements(beImpact("gpu/GPU-0", "GpuEccError", false, "COMPONENT_RESET"))))
	})

	It("opens an impact again after another field manager applied resolved: true to it with force",
		func(ctx SpecContext) {
			name := uniqueName("force")
			createNode(ctx, name)
			cleanupIncident(name)

			validated := withTests(failure(name, "GpuXidError"))
			service := newService(false)
			Expect(report(ctx, service, name, validated)).To(Succeed())

			resolveAsController(ctx, name, v1alpha1.IncidentTypeNodeFailed, "", "GpuXidError")
			Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(beImpact("", "GpuXidError", true, "REBOOT"))))

			Expect(report(ctx, service, name, validated)).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
				HaveExactElements(And(beImpact("", "GpuXidError", false, "REBOOT"),
					HaveField("ValidationTests", Not(BeEmpty()))))))
			Expect(appliedFields(incident, service.fieldManager(reporter, v1alpha1.IncidentTypeNodeFailed, ""))).To(
				ContainSubstring(`"f:resolved"`))
			Expect(appliedFields(incident, incidentcontroller.Name)).NotTo(ContainSubstring(`"f:resolved"`))
		})
})
