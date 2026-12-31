package service

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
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

	_, err := kubeclient.ApplySpec(ctx, env.Client, getIncident(ctx, name), spec, sharedtypes.IncidentController, true)
	Expect(err).NotTo(HaveOccurred())
}

// copyAsController applies a copy of the impact of the agent on each GPU to NodeFailed, as the controller does.
func copyAsController(ctx context.Context, name, reason string, gpus ...string) {
	GinkgoHelper()

	copies := make([]incidentv1alpha1.Impact, 0, len(gpus))
	for _, gpu := range gpus {
		copies = append(copies, incidentv1alpha1.Impact{
			Entity:         "gpu/" + gpu,
			Reason:         reason,
			Agent:          incidentv1alpha1.CopyAgent,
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
	It("keeps the copies of the incident controller out of the cap of impacts, and out of the resolves of the agent",
		func(ctx SpecContext) {
			name := uniqueName("copies")
			createNode(ctx, name)
			cleanupIncident(name)

			gpus := []string{"gpu-0", "gpu-1", "gpu-2", "gpu-3", "gpu-4", "gpu-5", "gpu-6"}

			service := newService(false)
			Expect(report(ctx, service, name, deviceFailure("GpuXidError", gpus...))).To(Succeed())
			copyAsController(ctx, name, "GpuXidError", gpus...)

			critical := deviceFailure("GpuXidError", append(gpus[1:], "gpu-7")...)
			Expect(report(ctx, service, name, critical, resolved(deviceFailure("GpuXidError", "gpu-0")))).To(Succeed())

			stored := getIncident(ctx, name)
			deviceFailed := findEntry(stored, incidentv1alpha1.IncidentTypeDeviceFailed)
			Expect(deviceFailed.Impact).To(And(
				HaveLen(len(gpus)+1),
				ContainElement(beImpact("gpu/gpu-0", "GpuXidError", true, "COMPONENT_RESET")),
				ContainElement(beImpact("gpu/gpu-7", "GpuXidError", false, "COMPONENT_RESET")),
			))

			unresolvedCopies := And(
				HaveLen(len(gpus)),
				HaveEach(And(HaveField("Agent", incidentv1alpha1.CopyAgent), HaveField("Resolved", BeFalse()))),
			)
			Expect(findEntry(stored, incidentv1alpha1.IncidentTypeNodeFailed).Impact).To(unresolvedCopies)
		})

	It("makes a resolved impact unresolved again for a new report of it: resolved is false again, the revision rises "+
		"from 1 to 2, and no impact is added",
		func(ctx SpecContext) {
			name := uniqueName("unresolved-again")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())

			resolvedImpact := HaveExactElements(And(
				beImpact("", "DeviceFellOffBus", true, "REBOOT"),
				HaveField("Revision", BeEquivalentTo(1)),
			))
			nodeFailed := findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))

			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			unresolvedImpact := HaveExactElements(And(
				beImpact("", "DeviceFellOffBus", false, "REBOOT"),
				HaveField("Revision", BeEquivalentTo(2)),
			))
			nodeFailed = findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", unresolvedImpact), "a report of an unresolved impact keeps its revision")
		})

	DescribeTable("refuses with FailedPrecondition the whole call that gives a stored impact another ladder, and "+
		"writes nothing",
		func(ctx SpecContext, resolvedFirst bool) {
			name := uniqueName("new-ladder")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"))).To(Succeed())

			if resolvedFirst {
				Expect(report(ctx, service, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())
			}

			version := getIncident(ctx, name).ResourceVersion

			otherLadder := failure(name, "DeviceFellOffBus")
			otherLadder.RemediationLadder = []*incidentv1.RemediationStep{
				{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REPLACE_VM"},
			}

			err := report(ctx, service, name, failure(name, "NvLinkDown"), otherLadder)
			Expect(err).To(beStatus(codes.FailedPrecondition, ErrRefused.Error()))

			ladderMessage := fmt.Sprintf("the recovery ladder of the entity %q, the reason %q", "", "DeviceFellOffBus")
			Expect(status.Convert(err).Message()).To(And(ContainSubstring(ladderMessage), ContainSubstring("is immutable")))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		},
		Entry("an unresolved impact", false),
		Entry("a resolved impact", true),
	)

	It("resolves each unresolved impact of a named reason that the call does not list as CRITICAL or WARNING, keeps an "+
		"impact withvalidation tests unresolved, and keeps the impacts of the reasons that the call does not name",
		func(ctx SpecContext) {
			name := uniqueName("full-state")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(
				ctx,
				service,
				name,
				deviceFailure("GpuXidError", "GPU-0", "GPU-1"),
				withTests(deviceFailure("GpuEccError", "GPU-0")),
				failure(name, "NvLinkDown"),
			)).To(Succeed())

			Expect(report(
				ctx,
				service,
				name,
				deviceFailure("GpuXidError", "GPU-1"),
				resolved(deviceFailure("GpuEccError", "GPU-1")),
			)).To(Succeed())

			incident := getIncident(ctx, name)
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", ConsistOf(
				beImpact("gpu/GPU-0", "GpuXidError", true, "COMPONENT_RESET"),
				beImpact("gpu/GPU-1", "GpuXidError", false, "COMPONENT_RESET"),
				beImpact("gpu/GPU-0", "GpuEccError", false, "COMPONENT_RESET"),
			)))
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(
				HaveField("Impact", HaveExactElements(beImpact("", "NvLinkDown", false, "REBOOT"))),
			)
		})

	DescribeTable("keeps a node-entry impact unresolved while a CRITICAL or WARNING incident of the call has its reason",
		func(ctx SpecContext, call []*incidentv1.Incident) {
			name := uniqueName("one-call")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, gpuRebootFailure("GPU-0", "GPU-1"))).To(Succeed())
			Expect(report(ctx, service, name, call...)).To(Succeed())

			incident := getIncident(ctx, name)
			unresolvedImpact := HaveExactElements(beImpact("", "GpuFellOffBus", false, "REBOOT"))
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", unresolvedImpact))
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", BeEmpty()))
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
			nodeFailed := findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))
		})

	DescribeTable("resolves only the impact of the entity of the RESOLVED when the node and a device have unresolved "+
		"impacts of onereason, and the call lists the other entity as CRITICAL",
		func(ctx SpecContext, resolves func(nodeName string) []*incidentv1.Incident, nodeResolved, deviceResolved bool) {
			name := uniqueName("one-reason")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "GpuXidError"), warning(deviceFailure("GpuXidError", "GPU-0")))).
				To(Succeed())
			Expect(report(ctx, service, name, resolves(name)...)).To(Succeed())

			incident := getIncident(ctx, name)
			nodeImpacts := HaveExactElements(beImpact("", "GpuXidError", nodeResolved, "REBOOT"))
			deviceImpacts := HaveExactElements(beImpact("gpu/GPU-0", "GpuXidError", deviceResolved, "COMPONENT_RESET"))

			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", nodeImpacts))
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact", deviceImpacts))
		},
		Entry(
			"a RESOLVED of the device, and the node as CRITICAL: the impact of the node stays unresolved",
			func(nodeName string) []*incidentv1.Incident {
				return []*incidentv1.Incident{
					failure(nodeName, "GpuXidError"),
					resolved(deviceFailure("GpuXidError", "GPU-0")),
				}
			},
			false,
			true,
		),
		Entry(
			"a RESOLVED of the node, and the device as CRITICAL: the impact of the device stays unresolved",
			func(nodeName string) []*incidentv1.Incident {
				return []*incidentv1.Incident{
					warning(deviceFailure("GpuXidError", "GPU-0")),
					resolvedReport(nodeName, "GpuXidError"),
				}
			},
			true,
			false,
		),
	)

	It("keeps the impacts of the agent that a call does not name, unresolved or resolved, as they are",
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
			Expect(report(ctx, service, name, resolvedReport(name, "DeviceFellOffBus"))).To(Succeed())
			before := getIncident(ctx, name)

			Expect(report(ctx, service, name, failure(name, "NvLinkDown"))).To(Succeed())

			after := getIncident(ctx, name)
			Expect(findEntry(after, incidentv1alpha1.IncidentTypeDeviceFailed).Impact).
				To(Equal(findEntry(before, incidentv1alpha1.IncidentTypeDeviceFailed).Impact))
			oldAndNew := HaveExactElements(
				Equal(findEntry(before, incidentv1alpha1.IncidentTypeNodeFailed).Impact[0]),
				beImpact("", "NvLinkDown", false, "REBOOT"),
			)
			Expect(findEntry(after, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", oldAndNew))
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
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", impactsOfBoth))

			mine := service.fieldManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			other := service.fieldManager(otherAgent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			Expect(appliedFields(incident, mine)).To(And(ContainSubstring(agent), Not(ContainSubstring(otherAgent))))
			Expect(appliedFields(incident, other)).To(And(ContainSubstring(otherAgent), Not(ContainSubstring(agent))))
		})

	DescribeTable("refuses with FailedPrecondition a call with a RESOLVED that names the entity of an unresolved impact "+
		"withvalidation tests, also when the call lists the reason as CRITICAL on another entity, and writes nothing",
		func(
			ctx SpecContext,
			tested func(nodeName string) *incidentv1.Incident,
			resolves func(nodeName string) []*incidentv1.Incident,
		) {
			name := uniqueName("auto-resolve")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(true)
			Expect(report(ctx, service, name, withTests(tested(name)))).To(Succeed())
			version := getIncident(ctx, name).ResourceVersion

			call := append(resolves(name), failure(name, "NvLinkDown"))
			Expect(report(ctx, service, name, call...)).To(
				beStatus(codes.FailedPrecondition, "which has validation tests"),
			)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
			expectReport(ctx, name, call[0])
		},
		Entry(
			"the impact of a device",
			func(string) *incidentv1.Incident { return deviceFailure("GpuXidError", "GPU-0") },
			func(string) []*incidentv1.Incident {
				return []*incidentv1.Incident{resolved(deviceFailure("GpuXidError", "GPU-0"))}
			},
		),
		Entry(
			"the impact of the node, while the call lists the reason as CRITICAL on a device",
			func(nodeName string) *incidentv1.Incident { return failure(nodeName, "GpuXidError") },
			func(nodeName string) []*incidentv1.Incident {
				return []*incidentv1.Incident{resolvedReport(nodeName, "GpuXidError"), deviceFailure("GpuXidError", "GPU-0")}
			},
		),
	)

	It("accepts a RESOLVED for an impact with validation tests after the validation resolved it, and writes nothing",
		func(ctx SpecContext) {
			name := uniqueName("auto-resolved")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, withTests(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			resolveAsController(ctx, name, incidentv1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0", "GpuXidError")
			version := getIncident(ctx, name).ResourceVersion

			Expect(report(ctx, service, name, resolved(deviceFailure("GpuXidError", "GPU-0")))).To(Succeed())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(version))
		})

	It("adds an unresolved impact to each entry for a reason that an agent reports at two "+
		"severities", func(ctx SpecContext) {
		name := uniqueName("two-severities")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(false)
		Expect(report(ctx, service, name, deviceFailure("GpuEccError", "GPU-0"))).To(Succeed())
		Expect(report(ctx, service, name, warning(deviceFailure("GpuEccError", "GPU-0")))).To(Succeed())

		incident := getIncident(ctx, name)
		unresolvedImpact := HaveExactElements(beImpact("gpu/GPU-0", "GpuEccError", false, "COMPONENT_RESET"))
		Expect(findEntry(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", unresolvedImpact))
		Expect(findEntry(incident, incidentv1alpha1.IncidentTypeDeviceDegraded)).To(HaveField("Impact", unresolvedImpact))
	})

	It("makes an impact unresolved again after another field manager applied resolved: true to it with force",
		func(ctx SpecContext) {
			name := uniqueName("force")
			createNode(ctx, name)
			cleanupIncident(name)

			validated := withTests(failure(name, "GpuXidError"))
			service := newService(false)
			Expect(report(ctx, service, name, validated)).To(Succeed())

			resolveAsController(ctx, name, incidentv1alpha1.IncidentTypeNodeFailed, "", "GpuXidError")

			resolvedImpact := HaveExactElements(beImpact("", "GpuXidError", true, "REBOOT"))
			nodeFailed := findEntry(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", resolvedImpact))

			Expect(report(ctx, service, name, validated)).To(Succeed())

			incident := getIncident(ctx, name)
			unresolvedWithTests := HaveExactElements(And(
				beImpact("", "GpuXidError", false, "REBOOT"),
				HaveField("ValidationTests", Not(BeEmpty())),
			))
			Expect(findEntry(incident, incidentv1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact", unresolvedWithTests))
			agentManager := service.fieldManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")
			Expect(appliedFields(incident, agentManager)).To(ContainSubstring(`"f:resolved"`))
			Expect(appliedFields(incident, sharedtypes.IncidentController)).NotTo(ContainSubstring(`"f:resolved"`))
		})
})
