package validation

import (
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/validation/field"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// incidentNode is the node of the Incident of the specs.
const incidentNode = "node-1"

// The agents of the specs: the service accounts of their tokens, as namespace/name.
const (
	// gpuMonitor is the agent that reports the GPUs.
	gpuMonitor = "monitors/gpu-monitor"
	// healthCheck is the agent that reports the node.
	healthCheck = "monitors/health-check"
	// incidentController is the agent of the incident controller: the agent of its copies.
	incidentController = "kube-accelerator-health-operator/incident-controller"
)

// nodeSelector returns the selector of the node of the Incident.
func nodeSelector() *incidentv1alpha1.EntitySelector {
	return &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: incidentNode}
}

// gpuImpact returns an open impact of the GPU with the ID, as the GPU monitor reports it with validation tests.
func gpuImpact(id string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Entity:          "gpu/" + id,
		Reason:          "GpuXidError",
		Agent:           gpuMonitor,
		ValidationTests: []string{"dcgm-diag"},
		RecoveryLadder:  []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
	}
}

// nodeImpact returns an open impact of the node with the reason, as the health check reports it.
func nodeImpact(reason string) incidentv1alpha1.Impact {
	return incidentv1alpha1.Impact{
		Reason:         reason,
		Agent:          healthCheck,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
	}
}

// validSpec returns the spec of an Incident as the API server writes it: the four entries, a GPU and the node failed.
func validSpec() *incidentv1alpha1.IncidentSpec {
	return &incidentv1alpha1.IncidentSpec{
		NodeMeta: &incidentv1alpha1.NodeMeta{Name: incidentNode, UID: "node-uid"},
		Incidents: []incidentv1alpha1.IncidentEntry{
			{
				Type:   incidentv1alpha1.IncidentTypeDeviceFailed,
				Impact: []incidentv1alpha1.Impact{gpuImpact("gpu-0")},
			},
			{
				Type: incidentv1alpha1.IncidentTypeDeviceDegraded,
			},
			{
				Type:     incidentv1alpha1.IncidentTypeNodeFailed,
				Selector: nodeSelector(),
				Impact:   []incidentv1alpha1.Impact{nodeImpact("DeviceFellOffBus")},
			},
			{
				Type:     incidentv1alpha1.IncidentTypeNodeDegraded,
				Selector: nodeSelector(),
			},
		},
	}
}

// edited returns validSpec with the change, as the stored spec of an update.
func edited(change func(*incidentv1alpha1.IncidentSpec)) *incidentv1alpha1.IncidentSpec {
	spec := validSpec()
	change(spec)

	return spec
}

// written returns the spec of a write: old with the change, or validSpec with the change for a create with no old.
func written(
	old *incidentv1alpha1.IncidentSpec,
	change func(*incidentv1alpha1.IncidentSpec),
) *incidentv1alpha1.IncidentSpec {
	spec := validSpec()
	if old != nil {
		spec = old.DeepCopy()
	}

	change(spec)

	return spec
}

// copyOf returns the copy of impact in a node entry, as the incident controller writes it: its agent, no device step.
func copyOf(impact incidentv1alpha1.Impact) incidentv1alpha1.Impact {
	impact.Agent = incidentController
	impact.RecoveryLadder = []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}}

	return impact
}

// addCopy returns a change that adds the copy of the impact of the GPU with the ID to the node entry.
func addCopy(id string) func(*incidentv1alpha1.IncidentSpec) {
	return func(spec *incidentv1alpha1.IncidentSpec) {
		spec.Incidents[2].Impact = append(spec.Incidents[2].Impact, copyOf(gpuImpact(id)))
	}
}

// reopenedSource returns a change that opens the impact of gpu-0 again with the count 1 and other tests, as the service.
func reopenedSource(spec *incidentv1alpha1.IncidentSpec) {
	spec.Incidents[0].Impact[0].ReopenCount = 1
	spec.Incidents[0].Impact[0].ValidationTests = []string{"gpu-burn"}
}

// addGPUs returns a change that adds an open impact of count more GPUs to the entry of the GPU.
func addGPUs(count int) func(*incidentv1alpha1.IncidentSpec) {
	return func(spec *incidentv1alpha1.IncidentSpec) {
		for i := range count {
			spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact(fmt.Sprintf("gpu-%d", i+1)))
		}
	}
}

var _ = Describe("The check of a write of the spec of an Incident", func() {
	DescribeTable("accepts the write",
		func(writer Writer, old *incidentv1alpha1.IncidentSpec, change func(*incidentv1alpha1.IncidentSpec)) {
			Expect(ValidateIncidentSpec(written(old, change), old, writer, incidentController)).To(BeEmpty())
		},
		Entry(
			"a new impact before the old impact: the keys match the impacts",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append([]incidentv1alpha1.Impact{gpuImpact("gpu-1")}, spec.Incidents[0].Impact...)
			},
		),
		Entry(
			"the entries in another order: the types match the entries",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				slices.Reverse(spec.Incidents)
			},
		),

		Entry(
			"the incident controller that resolves two impacts with validation tests",
			IncidentController,
			edited(addGPUs(1)),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Resolved = true
				spec.Incidents[0].Impact[1].Resolved = true
			},
		),
		Entry(
			"the incident controller that adds a copy with a device entity to the node entry, before the old impact",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact = append(
					[]incidentv1alpha1.Impact{copyOf(gpuImpact("gpu-0"))},
					spec.Incidents[2].Impact...,
				)
			},
		),
		Entry(
			"the incident controller that opens a resolved copy again",
			IncidentController,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				addCopy("gpu-0")(spec)
				spec.Incidents[2].Impact[1].Resolved = true
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[1].Resolved = false
			},
		),
		Entry(
			"the incident controller that refreshes a copy after its source opens again: the sum of the counts of the "+
				"sources, the tests of the source, and open",
			IncidentController,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				addCopy("gpu-0")(spec)
				spec.Incidents[2].Impact[1].Resolved = true
				reopenedSource(spec)
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[1].Resolved = false
				spec.Incidents[2].Impact[1].ReopenCount = 1
				spec.Incidents[2].Impact[1].ValidationTests = []string{"gpu-burn"}
			},
		),
		Entry(
			"an impact that opens again with a reopen count one higher",
			APIServer,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Resolved = true
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Resolved = false
				spec.Incidents[0].Impact[0].ReopenCount = 1
			},
		),
		Entry(
			"eight impacts and two copies: the cap of impacts does not count the copies",
			APIServer,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				addGPUs(6)(spec)
				addCopy("gpu-0")(spec)
				addCopy("gpu-1")(spec)
			}),
			func(*incidentv1alpha1.IncidentSpec) {},
		),
	)

	DescribeTable("refuses the write",
		func(
			writer Writer,
			old *incidentv1alpha1.IncidentSpec,
			change func(*incidentv1alpha1.IncidentSpec),
			errorType field.ErrorType,
			paths ...string,
		) {
			expectedErrors := make([]any, 0, len(paths))
			for _, path := range paths {
				expectedErrors = append(expectedErrors, And(HaveField("Type", errorType), HaveField("Field", path)))
			}

			Expect(ValidateIncidentSpec(written(old, change), old, writer, incidentController)).To(ConsistOf(expectedErrors...))
		},
		Entry(
			"a create with no nodeMeta",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.NodeMeta = nil
			},
			field.ErrorTypeRequired,
			"spec.nodeMeta",
		),
		Entry(
			"a change of the nodeMeta",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.NodeMeta.UID = "another-uid"
			},
			field.ErrorTypeForbidden,
			"spec.nodeMeta",
		),

		Entry(
			"two entries of one type",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				repeated := incidentv1alpha1.IncidentEntry{Type: incidentv1alpha1.IncidentTypeDeviceFailed}
				spec.Incidents = append(spec.Incidents, repeated)
			},
			field.ErrorTypeDuplicate,
			"spec.incidents[4].type",
		),
		Entry(
			"an entry that goes",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents = spec.Incidents[:3]
			},
			field.ErrorTypeForbidden,
			"spec.incidents",
		),

		Entry(
			"no selector on a node entry",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Selector = nil
			},
			field.ErrorTypeRequired,
			"spec.incidents[2].selector",
		),

		Entry(
			"a device impact with no entity",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Entity = ""
			},
			field.ErrorTypeRequired,
			"spec.incidents[0].impact[0].entity",
		),

		Entry(
			"an agent that is not namespace/name, such as the username of the service account",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[0].Agent = "system:serviceaccount:monitors:health-check"
			},
			field.ErrorTypeInvalid,
			"spec.incidents[2].impact[0].agent",
		),

		Entry(
			"an impact that goes",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = nil
			},
			field.ErrorTypeForbidden,
			"spec.incidents[0].impact",
		),
		Entry(
			"a change of the agent of an impact: the impact of the old key goes",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[0].Agent = gpuMonitor
			},
			field.ErrorTypeForbidden,
			"spec.incidents[2].impact",
		),
		Entry(
			"a change of the recovery ladder of an impact",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[0].RecoveryLadder = []incidentv1alpha1.RecoveryStep{
					{Scope: incidentv1alpha1.ScopeNode, Action: "REPLACE_VM"},
				}
			},
			field.ErrorTypeForbidden,
			"spec.incidents[2].impact[0].recoveryLadder",
		),
		Entry(
			"two impacts of one entity, reason and agent",
			APIServer,
			nil,
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("gpu-0"))
			},
			field.ErrorTypeDuplicate,
			"spec.incidents[0].impact[1]",
		),

		Entry(
			"the incident controller that adds an impact of another agent",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact = append(spec.Incidents[2].Impact, nodeImpact("KernelPanic"))
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that adds a copy to a device entry",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[1].Impact = append(spec.Incidents[1].Impact, copyOf(gpuImpact("gpu-0")))
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that changes the recovery ladder of a copy",
			IncidentController,
			edited(addCopy("gpu-0")),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[1].RecoveryLadder = nil
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that adds a copy with no entity",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				addCopy("gpu-0")(spec)
				spec.Incidents[2].Impact[1].Entity = ""
			},
			field.ErrorTypeRequired,
			"spec.incidents[2].impact[1].entity",
		),
		Entry(
			"the incident controller that changes the tests of a copy with no new count of its sources",
			IncidentController,
			edited(addCopy("gpu-0")),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[1].ValidationTests = []string{"gpu-burn"}
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that sets a count of a copy that is not the sum of the counts of its sources",
			IncidentController,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				addCopy("gpu-0")(spec)
				reopenedSource(spec)
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[2].Impact[1].ReopenCount = 2
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that adds a copy with a count that is not the sum of the counts of its sources",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				addCopy("gpu-0")(spec)
				spec.Incidents[2].Impact[1].ReopenCount = 1
			},
			field.ErrorTypeInvalid,
			"spec.incidents[2].impact[1].reopenCount",
		),
		Entry(
			"a new impact with a reopen count",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				reopened := gpuImpact("gpu-1")
				reopened.ReopenCount = 1
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, reopened)
			},
			field.ErrorTypeInvalid,
			"spec.incidents[0].impact[1].reopenCount",
		),
		Entry(
			"a reopen count that rises for an impact that stays open",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 1
			},
			field.ErrorTypeInvalid,
			"spec.incidents[0].impact[0].reopenCount",
		),
		Entry(
			"a reopen count that rises by two when the impact opens again",
			APIServer,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Resolved = true
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].Resolved = false
				spec.Incidents[0].Impact[0].ReopenCount = 2
			},
			field.ErrorTypeInvalid,
			"spec.incidents[0].impact[0].reopenCount",
		),
		Entry(
			"a lower reopen count",
			APIServer,
			edited(func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 2
			}),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 1
			},
			field.ErrorTypeInvalid,
			"spec.incidents[0].impact[0].reopenCount",
		),
		Entry(
			"a user who sets a reopen count",
			User,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 1
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"the incident controller that sets the reopen count of an impact",
			IncidentController,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact[0].ReopenCount = 1
			},
			field.ErrorTypeForbidden,
			"spec",
		),
		Entry(
			"seven entries of the API server, with one error before the checks of the entries",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				for range 4 {
					spec.Incidents = append(spec.Incidents, spec.Incidents[0])
				}
			},
			field.ErrorTypeTooMany,
			"spec.incidents",
		),
		Entry(
			"an entry with nine impacts, with one error before the checks of the impacts",
			APIServer,
			validSpec(),
			func(spec *incidentv1alpha1.IncidentSpec) {
				for range 8 {
					spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("gpu-0"))
				}
			},
			field.ErrorTypeTooMany,
			"spec.incidents[0].impact",
		),
		Entry(
			"a user who pauses an Incident whose old spec has an entry with nine impacts",
			User,
			edited(addGPUs(8)),
			func(spec *incidentv1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = spec.Incidents[0].Impact[:1]
				spec.ResponsePaused = true
			},
			field.ErrorTypeTooMany,
			"oldSpec.incidents[0].impact",
		),
	)

	It("splits an entity at its first slash, so that a match can have a slash", func() {
		nic := incidentv1alpha1.EntitySelector{Kind: "nic", Match: "pci/0000:3b:00.0"}

		selector, ok := incidentv1alpha1.SelectorOf(incidentv1alpha1.EntityOf(nic))
		Expect(ok).To(BeTrue())
		Expect(selector).To(Equal(nic))
	})
})
