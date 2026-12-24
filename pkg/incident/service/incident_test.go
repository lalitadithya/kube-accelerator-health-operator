package service

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// gpuRebootFailure is a CRITICAL incident of the GPUs whose first step reboots the node: an impact of the node entry.
func gpuRebootFailure(gpus ...string) *incidentv1.Incident {
	incident := deviceFailure("GpuFellOffBus", gpus...)
	incident.RemediationLadder = []*incidentv1.RemediationStep{
		{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
	}

	return incident
}

// withTests returns the incident with a validation test, whose pass resolves its impacts.
func withTests(incident *incidentv1.Incident) *incidentv1.Incident {
	incident.ValidationTests = []string{"dcgm-diag"}

	return incident
}

// appliesOf returns a client of the suite that records the field manager of each apply in managers.
func appliesOf(managers *[]string) client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Apply: func(
			ctx context.Context,
			wrapped client.WithWatch,
			obj runtime.ApplyConfiguration,
			opts ...client.ApplyOption,
		) error {
			fieldManager := (&client.ApplyOptions{}).ApplyOptions(opts).FieldManager
			*managers = append(*managers, fieldManager)

			return wrapped.Apply(ctx, obj, opts...)
		},
	})
}

var _ = Describe("The maps of a call", func() {
	DescribeTable("puts an impact in the entry of its type: from the status, the impact scope, and the first step scope",
		func(
			ctx SpecContext,
			device *incidentv1.Impact,
			status incidentv1.IncidentStatus,
			first incidentv1.ScopeType,
			entryType incidentv1alpha1.IncidentType,
			entity string,
		) {
			name := uniqueName("entry-type")
			createNode(ctx, name)
			cleanupIncident(name)

			impact := nodeImpact(name)
			if device != nil {
				impact = device
			}

			incident := &incidentv1.Incident{
				Reason: "GpuXidError",
				Impact: []*incidentv1.Impact{impact},
				Status: status,
				RemediationLadder: []*incidentv1.RemediationStep{
					{Scope: first, SuggestedAction: "RESTART_BM"},
					{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REPLACE_VM"},
				},
			}
			Expect(report(ctx, newService(false), name, incident)).To(Succeed())

			for _, entry := range getIncident(ctx, name).Spec.Incidents {
				if entry.Type != entryType {
					Expect(entry.Impact).To(BeEmpty(), "the impacts of %s", entry.Type)

					continue
				}

				Expect(entry.Impact).To(HaveExactElements(beImpact(entity, "GpuXidError", false, "RESTART_BM", "REPLACE_VM")))
			}
		},
		Entry(
			"a device, and a first step on the device",
			deviceImpact("GPU-0"),
			incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_DEVICE,
			incidentv1alpha1.IncidentTypeDeviceFailed,
			"gpu/GPU-0",
		),
		Entry(
			"a WARNING of a device, and a first step on the device",
			deviceImpact("GPU-0"),
			incidentv1.IncidentStatus_WARNING,
			incidentv1.ScopeType_DEVICE,
			incidentv1alpha1.IncidentTypeDeviceDegraded,
			"gpu/GPU-0",
		),
		Entry(
			"a device by its name, and a first step on the device",
			&incidentv1.Impact{
				Scope:         incidentv1.ScopeType_DEVICE,
				ComponentKind: "nic",
				Identifier:    &incidentv1.Impact_Name{Name: "mlx5_0"},
			},
			incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_DEVICE,
			incidentv1alpha1.IncidentTypeDeviceFailed,
			"nic/mlx5_0",
		),
		Entry(
			"a device, and a first step on the node",
			deviceImpact("GPU-0"),
			incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_NODE,
			incidentv1alpha1.IncidentTypeNodeFailed,
			"",
		),
		Entry(
			"a WARNING of a device, and a first step on the node",
			deviceImpact("GPU-0"),
			incidentv1.IncidentStatus_WARNING,
			incidentv1.ScopeType_NODE,
			incidentv1alpha1.IncidentTypeNodeDegraded,
			"",
		),
		Entry(
			"the node, also with a first step on a device",
			nil,
			incidentv1.IncidentStatus_CRITICAL,
			incidentv1.ScopeType_DEVICE,
			incidentv1alpha1.IncidentTypeNodeFailed,
			"",
		),
		Entry(
			"a WARNING of the node",
			nil,
			incidentv1.IncidentStatus_WARNING,
			incidentv1.ScopeType_NODE,
			incidentv1alpha1.IncidentTypeNodeDegraded,
			"",
		),
	)

	It("sets the validation tests on the impacts of an incident with validation tests, and only on them",
		func(ctx SpecContext) {
			name := uniqueName("auto-resolve")
			createNode(ctx, name)
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, withTests(failure(name, "GpuXidError")), failure(name, "NvLinkDown"))).
				To(Succeed())

			testsOnlyOnTheFirst := ConsistOf(
				And(HaveField("Reason", "GpuXidError"), HaveField("ValidationTests", Equal([]string{"dcgm-diag"}))),
				And(HaveField("Reason", "NvLinkDown"), HaveField("ValidationTests", BeEmpty())),
			)
			nodeFailed := entryOfType(getIncident(ctx, name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailed).To(HaveField("Impact", testsOnlyOnTheFirst))
		})

	It("applies only the field managers whose impacts the call changes, each with all the reasons of its entity",
		func(ctx SpecContext) {
			name := uniqueName("changed-managers")
			createNode(ctx, name)
			cleanupIncident(name)

			Expect(report(ctx, newService(false), name, deviceFailure("GpuXidError", "GPU-0", "GPU-1"))).To(Succeed())

			var managers []string

			service := serviceOf(appliesOf(&managers), env.Client, false, nil)
			Expect(report(ctx, service, name, deviceFailure("NvLinkDown", "GPU-0"), deviceFailure("GpuXidError", "GPU-1"))).
				To(Succeed())

			gpu0 := service.fieldManager(agent, incidentv1alpha1.IncidentTypeDeviceFailed, "gpu/GPU-0")
			Expect(managers).To(HaveExactElements(gpu0))

			incident := getIncident(ctx, name)
			deviceImpacts := ConsistOf(
				beImpact("gpu/GPU-0", "GpuXidError", false, "COMPONENT_RESET"),
				beImpact("gpu/GPU-0", "NvLinkDown", false, "COMPONENT_RESET"),
				beImpact("gpu/GPU-1", "GpuXidError", false, "COMPONENT_RESET"),
			)
			Expect(entryOfType(incident, incidentv1alpha1.IncidentTypeDeviceFailed)).To(HaveField("Impact", deviceImpacts))
			Expect(appliedFields(incident, gpu0)).To(And(ContainSubstring("GpuXidError"), ContainSubstring("NvLinkDown")))
		})
})
