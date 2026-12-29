package service

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/controller"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// resolveAsController applies resolved: true to the impact of the agent as the incident controller does.
func resolveAsController(
	ctx context.Context,
	name string,
	entryType incidentv1alpha1.IncidentType,
	entity string,
	reason string,
) {
	GinkgoHelper()

	resolvedImpact := incidentv1alpha1.Impact{
		Entity:   entity,
		Reason:   reason,
		Agent:    agent,
		Resolved: true,
	}
	spec := &incidentv1alpha1.IncidentSpec{
		Incidents: []incidentv1alpha1.IncidentEntry{
			{
				Type:   entryType,
				Impact: []incidentv1alpha1.Impact{resolvedImpact},
			},
		},
	}

	_, err := kubeclient.ApplySpec(ctx, env.Client, getIncident(ctx, name), spec, incidentcontroller.Name, true)
	Expect(err).NotTo(HaveOccurred())
}

// controllerAgent is the agent of the copies of the incident controller: namespace/name of its service account.
const controllerAgent = "kube-accelerator-health-operator/incident-controller"

// copyAsController applies a copy of the impact of the agent on each GPU to NodeFailed, as the controller does.
func copyAsController(ctx context.Context, name, reason string, gpus ...string) {
	GinkgoHelper()

	copies := make([]incidentv1alpha1.Impact, 0, len(gpus))
	for _, gpu := range gpus {
		copies = append(copies, incidentv1alpha1.Impact{
			Entity:         "gpu/" + gpu,
			Reason:         reason,
			Agent:          controllerAgent,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
		})
	}

	spec := &incidentv1alpha1.IncidentSpec{
		Incidents: []incidentv1alpha1.IncidentEntry{
			{
				Type:   incidentv1alpha1.IncidentTypeNodeFailed,
				Impact: copies,
			},
		},
	}

	_, err := kubeclient.ApplySpec(ctx, env.Client, getIncident(ctx, name), spec, "escalation", true)
	Expect(err).NotTo(HaveOccurred())
}

var _ = Describe("The forward merge of a call", func() {
	It("keeps the copies of the incident controller out of the cap of impacts, and out of a RESOLVED of the agent",
		func(ctx SpecContext) {
			name := uniqueName("copies")
			createNode(ctx, name)
			cleanupIncident(name)

			gpus := []string{"gpu-0", "gpu-1", "gpu-2", "gpu-3", "gpu-4", "gpu-5", "gpu-6", "gpu-7"}

			service, err := NewIncidentService(ctx, env.Client, env.Client, false, nil, WithIncidentController(controllerAgent))
			Expect(err).NotTo(HaveOccurred())
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", gpus...))).To(Succeed())
			copyAsController(ctx, name, "GpuXidError", gpus...)

			Expect(report(ctx, service, name, resolved(deviceFailure("GpuXidError", "gpu-0")))).To(Succeed())

			stored := getIncident(ctx, name)
			deviceFailed := entryOfType(stored, incidentv1alpha1.IncidentTypeDeviceFailed)
			Expect(deviceFailed.Impact).To(ContainElement(beImpact("gpu/gpu-0", "GpuXidError", true, "COMPONENT_RESET")))

			openCopies := And(
				HaveLen(len(gpus)),
				HaveEach(And(HaveField("Agent", controllerAgent), HaveField("Resolved", BeFalse()))),
			)
			Expect(entryOfType(stored, incidentv1alpha1.IncidentTypeNodeFailed).Impact).To(openCopies)
		})

	It("opens a resolved impact again for a new report of it: resolved is false again, the reopen count rises by one, "+
		"and no impact is added",
		func(ctx SpecContext) {
			name := uniqueName("reopen")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())

			resolvedImpact := HaveExactElements(And(
				beImpact("", "DeviceFellOffBus", true, "REBOOT"),
				HaveField("ReopenCount", BeZero()),
			))
			nodeFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))

			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			openImpact := HaveExactElements(And(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				HaveField("ReopenCount", BeEquivalentTo(1)),
			))
			nodeFailed = entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", openImpact), "a report of an open impact keeps its count")
		})

	DescribeTable("refuses with FailedPrecondition the whole call that gives a stored impact another ladder, and "+
		"writes nothing",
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

			otherLadder := failure(name, "DeviceFellOffBus")
			otherLadder.RemediationLadder = []*incidentv1.RemediationStep{
				{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REPLACE_VM"},
			}

			err := report(ctx, service, name, failure(name, "NvLinkDown"), otherLadder)
			Expect(err).To(beStatus(codes.FailedPrecondition, ErrLadderChanged.Error()))

			ladderMessage := fmt.Sprintf("the impact %q of Node %s", "DeviceFellOffBus", name)
			Expect(status.Convert(err).Message()).To(ContainSubstring(ladderMessage))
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

			onlyFirstResolved := ConsistOf(
				beImpact("gpu/GPU-0", "GpuXidError", true, "COMPONENT_RESET"),
				beImpact("gpu/GPU-1", "GpuXidError", false, "COMPONENT_RESET"),
			)
			deviceFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeDeviceFailed)
			Expect(deviceFailed).To(HaveField("Impact", onlyFirstResolved))
		},
		Entry(
			"a call with only the RESOLVED incident",
			[]*incidentv1.Incident{resolved(deviceFailure("GpuXidError", "GPU-0"))},
		),
		Entry(
			"a call that has the reason open on another device",
			[]*incidentv1.Incident{
				deviceFailure("GpuXidError", "GPU-1"),
				resolved(deviceFailure("GpuXidError", "GPU-0")),
			},
		),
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
			openImpact := HaveExactElements(beImpact("", "GpuFellOffBus", false, "REBOOT"))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", openImpact))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
		},
		Entry(
			"the RESOLVED incident first, then a CRITICAL one",
			[]*incidentv1.Incident{resolved(gpuRebootFailure("GPU-0")), gpuRebootFailure("GPU-1")},
		),
		Entry(
			"a CRITICAL incident first, then the RESOLVED one",
			[]*incidentv1.Incident{gpuRebootFailure("GPU-1"), resolved(gpuRebootFailure("GPU-0"))},
		),
	)

	It("resolves the impact of a node entry when no CRITICAL or WARNING incident of the call has its reason: a "+
		"RESOLVED incident, and a CRITICAL incident of another reason",
		func(ctx SpecContext) {
			name := uniqueName("all-resolved")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())
			Expect(report(ctx, service, name, resolved(gpuRebootFailure("GPU-0")), deviceFailure("GpuXidError", "GPU-1"))).
				To(Succeed())

			resolvedImpact := ContainElement(beImpact("", "GpuFellOffBus", true, "REBOOT"))
			nodeFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))
		})

	DescribeTable("resolves only the impact of the RESOLVED when the node and a device have open impacts of one reason",
		func(ctx SpecContext, end func(nodeName string) *incidentv1.Incident, nodeResolved, deviceResolved bool) {
			name := uniqueName("one-reason")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", "GPU-0"))).To(Succeed())
			Expect(report(ctx, service, name, end(name))).To(Succeed())

			incident := getIncident(ctx, name)
			nodeImpacts := HaveExactElements(beImpact("", "GpuXidError", nodeResolved, "REBOOT"))
			deviceImpacts := HaveExactElements(beImpact("gpu/GPU-0", "GpuXidError", deviceResolved, "COMPONENT_RESET"))

			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", nodeImpacts))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", deviceImpacts))
		},
		Entry(
			"a RESOLVED of the device: the impact of the node stays open",
			func(string) *incidentv1.Incident {
				return resolved(deviceFailure("GpuXidError", "GPU-0"))
			},
			false,
			true,
		),
		Entry(
			"a RESOLVED of the node: the impact of the device stays open",
			func(nodeName string) *incidentv1.Incident {
				return recovery(nodeName, "GpuXidError")
			},
			true,
			false,
		),
	)

	It("resolves the node-entry impact of a device incident whose first step is on the node for a RESOLVED of the device",
		func(ctx SpecContext) {
			name := uniqueName("node-step")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0"))).To(Succeed())
			Expect(report(ctx, service, name, resolved(gpuRebootFailure("GPU-0")))).To(Succeed())

			incident := getIncident(ctx, name)
			resolvedImpact := HaveExactElements(beImpact("", "GpuFellOffBus", true, "REBOOT"))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", resolvedImpact))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
		})

	It("keeps the impacts of the agent that a call does not name, open or resolved, as they are",
		func(ctx SpecContext) {
			name := uniqueName("backfill")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(
				ctx,
				service,
				name,
				failure(name, "DeviceFellOffBus"),
				withTests(deviceFailure("GpuXidError", "GPU-0")),
			)).To(Succeed())
			Expect(report(ctx, service, name, recovery(name, "DeviceFellOffBus"))).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())

			after := getIncident(ctx, name)
			Expect(entryOfType(after, incidentv1alpha1.IncidentTypeDeviceFailed).Impact).
				To(Equal(entryOfType(before, incidentv1alpha1.IncidentTypeDeviceFailed).Impact))
			oldAndNew := HaveExactElements(
				Equal(entryOfType(before, incidentv1alpha1.IncidentTypeNodeFailed).Impact[0]),
				beImpact("", "NvLinkDown", false, "REBOOT"),
			)
			Expect(entryOfType(after, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", oldAndNew))
		})

	It("keeps the impacts of another agent, and makes each agent the manager of its own impacts",
		func(ctx SpecContext) {
			name := uniqueName("two-agents")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(reportAs(ctx, service, agent, name, failure(name, "GpuXidError"))).To(Succeed())
			Expect(reportAs(ctx, service, otherAgent, name, failure(name, "GpuXidError"))).To(Succeed())

			incident := getIncident(ctx, name)
			impactsOfBoth := ConsistOf(
				And(HaveField("Reason", "GpuXidError"), HaveField("Agent", agent), HaveField("Resolved", false)),
				And(HaveField("Reason", "GpuXidError"), HaveField("Agent", otherAgent), HaveField("Resolved", false)),
			)
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", impactsOfBoth))

			mine := service.fieldManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			other := service.fieldManager(otherAgent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			Expect(appliedFields(incident, mine)).To(And(ContainSubstring(agent), Not(ContainSubstring(otherAgent))))
			Expect(appliedFields(incident, other)).To(And(ContainSubstring(otherAgent), Not(ContainSubstring(agent))))
		})

	It("refuses with FailedPrecondition a RESOLVED for an open impact with validation tests, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("auto-end")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(true)
			Expect(report(ctx, service, name, withTests(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			end := resolved(deviceFailure("GpuXidError", "GPU-0"))
			Expect(report(ctx, service, name, end, failure(name, "NvLinkDown"))).To(
				beStatus(codes.FailedPrecondition, "which has validation tests"),
			)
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
			resolveAsController(ctx, name, incidentv1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0", "GpuXidError")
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
		openImpact := HaveExactElements(beImpact("gpu/GPU-0", "GpuEccError", false, "COMPONENT_RESET"))
		Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", openImpact))
		Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact", openImpact))
	})

	It("opens an impact again after another field manager applied resolved: true to it with force",
		func(ctx SpecContext) {
			name := uniqueName("force")
			createNode(ctx, name)
			cleanupIncident(name)

			validated := withTests(failure(name, "GpuXidError"))
			service := newService(false)
			Expect(report(ctx, service, name, validated)).To(Succeed())

			resolveAsController(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, "", "GpuXidError")

			resolvedImpact := HaveExactElements(beImpact("", "GpuXidError", true, "REBOOT"))
			nodeFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))

			Expect(report(ctx, service, name, validated)).To(Succeed())

			incident := getIncident(ctx, name)
			openWithTests := HaveExactElements(And(
				beImpact("", "GpuXidError", false, "REBOOT"),
				HaveField("ValidationTests", Not(BeEmpty())),
			))
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", openWithTests))
			agentManager := service.fieldManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			Expect(appliedFields(incident, agentManager)).To(ContainSubstring(`"f:resolved"`))
			Expect(appliedFields(incident, incidentcontroller.Name)).NotTo(ContainSubstring(`"f:resolved"`))
		})
})
