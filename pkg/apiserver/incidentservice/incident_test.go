package incidentservice

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// gpuRebootFailure is a CRITICAL fault of the GPUs whose first step reboots the node: a fault of the node entry.
func gpuRebootFailure(gpus ...string) *incidentv1.Incident {
	incident := deviceFailure("GpuFellOffBus", gpus...)
	incident.RemediationLadder = []*incidentv1.RemediationStep{
		{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
	}

	return incident
}

// withTests returns the incident with a validation test, which makes its impacts autoResolveOnValidation.
func withTests(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.ValidationTests = []string{"dcgm-diag"}

	return incident
}

// appliesOf returns a client of the suite that records the field manager of each apply in managers.
func appliesOf(managers *[]string) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Apply: func(ctx context.Context, c client.WithWatch,
		obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
		*managers = append(*managers, (&client.ApplyOptions{}).ApplyOptions(opts).FieldManager)

		return c.Apply(ctx, obj, opts...)
	}})
}

var _ = Describe("The maps of a call", func() {
	DescribeTable("puts a fault in the entry of its type: from the status, the impact scope, and the first step scope",
		func(ctx SpecContext, device bool, status incidentv1.IncidentStatus, first incidentv1.ScopeType,
			entryType v1alpha1.IncidentType, entity string) {
			name := uniqueName("entry-type")
			createNode(ctx, name)
			cleanupIncident(name)

			impact := nodeImpact(name)
			if device {
				impact = deviceImpact("GPU-0")
			}

			Expect(report(ctx, newService(false), name, &incidentv1.Incident{Reason: "GpuXidError",
				Impact: []*incidentv1.Impact{impact}, Status: status, RemediationLadder: []*incidentv1.RemediationStep{
					{Scope: first, SuggestedAction: "RESTART_BM"},
					{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REPLACE_VM"},
				}})).To(Succeed())

			for _, entry := range getIncident(ctx, name).Spec.Incidents {
				if entry.Type != entryType {
					Expect(entry.Impact).To(BeEmpty(), "the impacts of %s", entry.Type)

					continue
				}

				Expect(entry.Impact).To(HaveExactElements(beImpact(entity, "GpuXidError", false, "RESTART_BM",
					"REPLACE_VM")))
			}
		},
		Entry("a device, and a first step on the device", true, incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_DEVICE, v1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0"),
		Entry("a WARNING of a device, and a first step on the device", true, incidentv1.IncidentStatus_WARNING,
			incidentv1.ScopeType_DEVICE, v1alpha1.IncidentTypeDeviceDegraded, "gpu/GPU-0"),
		Entry("a device, and a first step on the node", true, incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_NODE, v1alpha1.IncidentTypeNodeFailed, ""),
		Entry("a WARNING of a device, and a first step on the node", true, incidentv1.IncidentStatus_WARNING,
			incidentv1.ScopeType_NODE, v1alpha1.IncidentTypeNodeDegraded, ""),
		Entry("the node, also with a first step on a device", false, incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_DEVICE, v1alpha1.IncidentTypeNodeFailed, ""),
		Entry("a WARNING of the node", false, incidentv1.IncidentStatus_WARNING, incidentv1.ScopeType_NODE,
			v1alpha1.IncidentTypeNodeDegraded, ""),
	)

	It("sets the validation tests and autoResolveOnValidation on the impacts of an incident with validation tests, "+
		"and only on them", func(ctx SpecContext) {
		name := uniqueName("auto-resolve")
		createNode(ctx, name)
		cleanupIncident(name)

		Expect(report(ctx, newService(false), name, withTests(failure(name, "GpuXidError")),
			failure(name, "NvLinkDown"))).To(Succeed())

		Expect(failureOfType(getIncident(ctx, name), v1alpha1.IncidentTypeNodeFailed)).To(HaveField("Impact",
			ConsistOf(
				And(HaveField("Reason", reporter+"/GpuXidError"), HaveField("AutoResolveOnValidation", true),
					HaveField("ValidationTests", Equal([]string{"dcgm-diag"}))),
				And(HaveField("Reason", reporter+"/NvLinkDown"), HaveField("AutoResolveOnValidation", false),
					HaveField("ValidationTests", BeEmpty())))))
	})

	It("applies the impacts of each agent, entry type and entity with one field manager: agent- and a short hash",
		func(ctx SpecContext) {
			name := uniqueName("managers")
			createNode(ctx, name)
			cleanupIncident(name)

			service := newService(false)
			Expect(report(ctx, service, name, failure(name, "DeviceFellOffBus"), failure(name, "NvLinkDown"),
				deviceFailure("GpuXidError", "GPU-0", "GPU-1"))).To(Succeed())

			node := service.fieldManager(reporter, v1alpha1.IncidentTypeNodeFailed, "")
			gpu0 := service.fieldManager(reporter, v1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0")
			gpu1 := service.fieldManager(reporter, v1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-1")
			Expect([]string{node, gpu0, gpu1}).To(HaveEach(MatchRegexp(`^agent-[0-9a-f]{16}$`)))
			Expect(service.fieldManager(otherAgent, v1alpha1.IncidentTypeNodeFailed, "")).NotTo(Equal(node))
			Expect(service.fieldManager(reporter, v1alpha1.IncidentTypeNodeDegraded, "")).NotTo(Equal(node))

			incident := getIncident(ctx, name)
			Expect(appliedFields(incident, node)).To(And(ContainSubstring(reporter+"/DeviceFellOffBus"),
				ContainSubstring(reporter+"/NvLinkDown"), Not(ContainSubstring("GPU-"))))
			Expect(appliedFields(incident, gpu0)).To(And(ContainSubstring("gpu/GPU-0"),
				Not(ContainSubstring("gpu/GPU-1"))))
			Expect(appliedFields(incident, gpu1)).To(And(ContainSubstring("gpu/GPU-1"),
				Not(ContainSubstring("gpu/GPU-0"))))
		})

	It("applies only the field managers whose impacts the call changes, each with all the reasons of its entity",
		func(ctx SpecContext) {
			name := uniqueName("changed-managers")
			createNode(ctx, name)
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, deviceFailure("GpuXidError", "GPU-0", "GPU-1"))).
				To(Succeed())

			var managers []string

			service := serviceOf(appliesOf(&managers), env.Client, false, nil)
			Expect(report(ctx, service, name, deviceFailure("NvLinkDown", "GPU-0"),
				deviceFailure("GpuXidError", "GPU-1"))).To(Succeed())

			gpu0 := service.fieldManager(reporter, v1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0")
			Expect(managers).To(HaveExactElements(gpu0))

			incident := getIncident(ctx, name)
			Expect(failureOfType(incident, v1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", ConsistOf(
				beImpact("gpu/GPU-0", "GpuXidError", false, "COMPONENT_RESET"),
				beImpact("gpu/GPU-0", "NvLinkDown", false, "COMPONENT_RESET"),
				beImpact("gpu/GPU-1", "GpuXidError", false, "COMPONENT_RESET"))))
			Expect(appliedFields(incident, gpu0)).To(And(ContainSubstring(reporter+"/GpuXidError"),
				ContainSubstring(reporter+"/NvLinkDown")))
		})
})
