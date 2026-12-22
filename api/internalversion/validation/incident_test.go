package validation

import (
	"fmt"
	"slices"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
func nodeSelector() *v1alpha1.EntitySelector {
	return &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: incidentNode}
}

// gpuImpact returns an open impact of the GPU with the ID, as the GPU monitor reports it with validation tests.
func gpuImpact(id string) v1alpha1.Impact {
	return v1alpha1.Impact{Entity: "gpu/" + id, Reason: "GpuXidError", Agent: gpuMonitor,
		ValidationTests: []string{"dcgm-diag"},
		RecoveryLadder:  []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}
}

// nodeImpact returns an open impact of the node with the reason, as the health check reports it.
func nodeImpact(reason string) v1alpha1.Impact {
	return v1alpha1.Impact{Reason: reason, Agent: healthCheck,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}}
}

// validSpec returns the spec of an Incident as the API server writes it: the four entries, a GPU and the node failed.
func validSpec() *v1alpha1.IncidentSpec {
	return &v1alpha1.IncidentSpec{
		NodeMeta: &v1alpha1.NodeMeta{Name: incidentNode, UID: "node-uid"},
		Incidents: []v1alpha1.IncidentEntry{
			{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{gpuImpact("gpu-0")}},
			{Type: v1alpha1.IncidentTypeDeviceDegraded},
			{Type: v1alpha1.IncidentTypeNodeFailed, Selector: nodeSelector(),
				Impact: []v1alpha1.Impact{nodeImpact("DeviceFellOffBus")}},
			{Type: v1alpha1.IncidentTypeNodeDegraded, Selector: nodeSelector()},
		},
	}
}

// edited returns validSpec with the change, as the stored spec of an update.
func edited(change func(*v1alpha1.IncidentSpec)) *v1alpha1.IncidentSpec {
	spec := validSpec()
	change(spec)

	return spec
}

// written returns the spec of a write: old with the change, or validSpec with the change for a create with no old.
func written(old *v1alpha1.IncidentSpec, change func(*v1alpha1.IncidentSpec)) *v1alpha1.IncidentSpec {
	spec := validSpec()
	if old != nil {
		spec = old.DeepCopy()
	}

	change(spec)

	return spec
}

// copyOf returns the copy of impact in a node entry, as the incident controller writes it: its agent, no device step.
func copyOf(impact v1alpha1.Impact) v1alpha1.Impact {
	impact.Agent = incidentController
	impact.RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}

	return impact
}

// addCopy returns a change that adds the copy of the impact of the GPU with the ID to the node failure.
func addCopy(id string) func(*v1alpha1.IncidentSpec) {
	return func(spec *v1alpha1.IncidentSpec) {
		spec.Incidents[2].Impact = append(spec.Incidents[2].Impact, copyOf(gpuImpact(id)))
	}
}

// addGPUs returns a change that adds an open impact of n more GPUs to the failure of the GPU.
func addGPUs(n int) func(*v1alpha1.IncidentSpec) {
	return func(spec *v1alpha1.IncidentSpec) {
		for i := range n {
			spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact(fmt.Sprintf("gpu-%d", i+1)))
		}
	}
}

var _ = Describe("The check of a write of the spec of an Incident", func() {
	DescribeTable("accepts the write",
		func(writer Writer, old *v1alpha1.IncidentSpec, change func(*v1alpha1.IncidentSpec)) {
			Expect(ValidateIncidentSpec(written(old, change), old, writer, incidentController)).To(BeEmpty())
		},
		Entry("a new impact before the old impact: the keys match the impacts", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact = append([]v1alpha1.Impact{gpuImpact("gpu-1")}, s.Incidents[0].Impact...)
			}),
		Entry("the entries in another order: the types match the entries", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				slices.Reverse(s.Incidents)
			}),

		Entry("the incident controller that resolves two impacts with validation tests", IncidentController,
			edited(addGPUs(1)), func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact[0].Resolved, s.Incidents[0].Impact[1].Resolved = true, true
			}),
		Entry("the incident controller that adds a copy with a device entity to the node failure, before the old "+
			"impact", IncidentController, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact = append([]v1alpha1.Impact{copyOf(gpuImpact("gpu-0"))}, s.Incidents[2].Impact...)
		}),
		Entry("the incident controller that opens a resolved copy again", IncidentController,
			edited(func(s *v1alpha1.IncidentSpec) {
				addCopy("gpu-0")(s)
				s.Incidents[2].Impact[1].Resolved = true
			}), func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[1].Resolved = false
			}),
		Entry("eight impacts and two copies: the cap of impacts does not count the copies", APIServer,
			edited(func(s *v1alpha1.IncidentSpec) {
				addGPUs(6)(s)
				addCopy("gpu-0")(s)
				addCopy("gpu-1")(s)
			}), func(*v1alpha1.IncidentSpec) {}),
	)

	DescribeTable("refuses the write",
		func(writer Writer, old *v1alpha1.IncidentSpec, change func(*v1alpha1.IncidentSpec), errorType field.ErrorType,
			paths ...string) {
			errs := make([]any, 0, len(paths))
			for _, path := range paths {
				errs = append(errs, And(HaveField("Type", errorType), HaveField("Field", path)))
			}

			Expect(ValidateIncidentSpec(written(old, change), old, writer, incidentController)).To(ConsistOf(errs...))
		},
		Entry("a create with no nodeMeta", APIServer, nil, func(s *v1alpha1.IncidentSpec) { s.NodeMeta = nil },
			field.ErrorTypeRequired, "spec.nodeMeta"),
		Entry("a change of the nodeMeta", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.UID = "another-uid"
		}, field.ErrorTypeForbidden, "spec.nodeMeta"),

		Entry("two entries of one type", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents = append(s.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed})
		}, field.ErrorTypeDuplicate, "spec.incidents[4].type"),
		Entry("an entry that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents = s.Incidents[:3]
		}, field.ErrorTypeForbidden, "spec.incidents"),

		Entry("no selector on a node entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Selector = nil
		}, field.ErrorTypeRequired, "spec.incidents[2].selector"),

		Entry("a device impact with no entity", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = ""
		}, field.ErrorTypeRequired, "spec.incidents[0].impact[0].entity"),

		Entry("an agent that is not namespace/name, such as the username of the service account", APIServer, nil,
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[0].Agent = "system:serviceaccount:monitors:health-check"
			}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].agent"),

		Entry("an impact that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = nil
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact"),
		Entry("a change of the agent of an impact: the impact of the old key goes", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[0].Agent = gpuMonitor
			}, field.ErrorTypeForbidden, "spec.incidents[2].impact"),
		Entry("a change of the recovery ladder of an impact", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
				Action: "REPLACE_VM"}}
		}, field.ErrorTypeForbidden, "spec.incidents[2].impact[0].recoveryLadder"),
		Entry("two impacts of one entity, reason and agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = append(s.Incidents[0].Impact, gpuImpact("gpu-0"))
		}, field.ErrorTypeDuplicate, "spec.incidents[0].impact[1]"),

		Entry("the incident controller that adds an impact of another agent", IncidentController, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact = append(s.Incidents[2].Impact, nodeImpact("KernelPanic"))
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that adds a copy to a device failure", IncidentController, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[1].Impact = append(s.Incidents[1].Impact, copyOf(gpuImpact("gpu-0")))
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that changes the ladder of a copy", IncidentController,
			edited(addCopy("gpu-0")), func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[1].RecoveryLadder = nil
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that adds a copy with no entity", IncidentController, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				addCopy("gpu-0")(s)
				s.Incidents[2].Impact[1].Entity = ""
			}, field.ErrorTypeRequired, "spec.incidents[2].impact[1].entity"),
	)

	It("splits an entity at its first slash, so that a match can have a slash", func() {
		nic := v1alpha1.EntitySelector{Kind: "nic", Match: "pci/0000:3b:00.0"}

		selector, ok := v1alpha1.SelectorOf(v1alpha1.EntityOf(nic))
		Expect(ok).To(BeTrue())
		Expect(selector).To(Equal(nic))
	})
})
