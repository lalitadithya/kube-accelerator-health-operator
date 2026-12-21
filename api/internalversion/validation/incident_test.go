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

// gpu returns the selector of the GPU with the ID.
func gpu(id string) *v1alpha1.EntitySelector {
	return &v1alpha1.EntitySelector{Kind: "GPU", Match: id}
}

// nodeSelector returns the selector of the node of the Incident.
func nodeSelector() *v1alpha1.EntitySelector {
	return &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: incidentNode}
}

// gpuImpact returns an open impact of the GPU with the ID, as the GPU monitor reports it.
func gpuImpact(id string) v1alpha1.Impact {
	return v1alpha1.Impact{Entity: gpu(id), Reason: "GpuXidError", Agent: "gpu-monitor",
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}
}

// nodeImpact returns an open impact of the node with the reason, as the health check reports it.
func nodeImpact(reason string) v1alpha1.Impact {
	return v1alpha1.Impact{Reason: reason, Agent: "health-check",
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}}
}

// validSpec returns the spec of an Incident as the API server writes it: a failure of a GPU and of the node.
func validSpec() *v1alpha1.IncidentSpec {
	return &v1alpha1.IncidentSpec{
		NodeMeta: &v1alpha1.NodeMeta{Name: incidentNode, UID: "node-uid"},
		Incidents: []v1alpha1.IncidentEntry{
			{Type: v1alpha1.IncidentTypeDeviceFailed, Impact: []v1alpha1.Impact{gpuImpact("gpu-0")}},
			{Type: v1alpha1.IncidentTypeNodeFailed, Selector: nodeSelector(),
				Impact: []v1alpha1.Impact{nodeImpact("DeviceFellOffBus")}},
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

// keep is the change of a write that keeps the spec.
func keep(*v1alpha1.IncidentSpec) {}

// pause sets responsePaused.
func pause(spec *v1alpha1.IncidentSpec) {
	spec.ResponsePaused = true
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
			Expect(ValidateIncidentSpec(written(old, change), old, writer)).To(BeEmpty())
		},
		Entry("a create by the API server", APIServer, nil, keep),
		Entry("a write by the API server that keeps the spec", APIServer, validSpec(), keep),
		Entry("a user that sets responsePaused", User, validSpec(), pause),
		Entry("a user that clears responsePaused", User, edited(pause), func(s *v1alpha1.IncidentSpec) {
			s.ResponsePaused = false
		}),
		Entry("a user write that keeps the spec, such as a change of the metadata", User, validSpec(), keep),

		Entry("a first nodeMeta on an Incident that has none", APIServer, edited(func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta = nil
		}), func(s *v1alpha1.IncidentSpec) { s.NodeMeta = &v1alpha1.NodeMeta{Name: incidentNode, UID: "node-uid"} }),
		Entry("a new impact and a new entry at the end of their lists", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact = append(s.Incidents[0].Impact, gpuImpact("gpu-1"))
				s.Incidents = append(s.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeDegraded,
					Selector: nodeSelector(), Impact: []v1alpha1.Impact{nodeImpact("NicLinkDown")}})
			}),
		Entry("a first reason of an impact with none", APIServer, edited(func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Reason = ""
		}), func(s *v1alpha1.IncidentSpec) { s.Incidents[1].Impact[0].Reason = "DeviceFellOffBus" }),
		Entry("a first ladder of an impact with none", APIServer, edited(func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].RecoveryLadder = nil
		}), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
				Action: "REBOOT"}}
		}),

		Entry("an impact that resolves", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Resolved = true
		}),
		Entry("a resolved impact that opens again", APIServer, edited(func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Resolved = true
		}), func(s *v1alpha1.IncidentSpec) { s.Incidents[0].Impact[0].Resolved = false }),
		Entry("two open impacts of one entity and reason, with another agent", APIServer, nil,
			func(s *v1alpha1.IncidentSpec) {
				other := gpuImpact("gpu-0")
				other.Agent = "dcgm-monitor"
				s.Incidents[0].Impact = append(s.Incidents[0].Impact, other)
			}),
		Entry("two impacts of one entity, reason and agent, with one resolved: the impact of a new ladder", APIServer,
			validSpec(), func(s *v1alpha1.IncidentSpec) {
				replaced := gpuImpact("gpu-0")
				replaced.RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}
				s.Incidents[0].Impact[0].Resolved = true
				s.Incidents[0].Impact = append(s.Incidents[0].Impact, replaced)
			}),

		Entry("8 impacts in all of the entries", APIServer, nil, addGPUs(6)),
	)

	DescribeTable("refuses the write",
		func(writer Writer, old *v1alpha1.IncidentSpec, change func(*v1alpha1.IncidentSpec), errorType field.ErrorType,
			paths ...string) {
			errs := make([]any, 0, len(paths))
			for _, path := range paths {
				errs = append(errs, And(HaveField("Type", errorType), HaveField("Field", path)))
			}

			Expect(ValidateIncidentSpec(written(old, change), old, writer)).To(ConsistOf(errs...))
		},
		Entry("a user that creates an Incident", User, nil, keep, field.ErrorTypeForbidden, "spec"),
		Entry("a user that resolves an impact", User, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Resolved = true
		}, field.ErrorTypeForbidden, "spec"),
		Entry("a user that sets responsePaused and changes the nodeMeta", User, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.ResponsePaused = true
				s.NodeMeta.UID = "another-uid"
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the API server that creates a paused Incident", APIServer, nil, pause, field.ErrorTypeForbidden,
			"spec.responsePaused"),
		Entry("the API server that sets responsePaused", APIServer, validSpec(), pause, field.ErrorTypeForbidden,
			"spec.responsePaused"),
		Entry("the API server that clears responsePaused", APIServer, edited(pause), func(s *v1alpha1.IncidentSpec) {
			s.ResponsePaused = false
		}, field.ErrorTypeForbidden, "spec.responsePaused"),

		Entry("a create with no nodeMeta", APIServer, nil, func(s *v1alpha1.IncidentSpec) { s.NodeMeta = nil },
			field.ErrorTypeRequired, "spec.nodeMeta"),
		Entry("a create with no UID of the Node", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.UID = ""
		}, field.ErrorTypeRequired, "spec.nodeMeta.uid"),
		Entry("a create with no name of the Node", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.Name = ""
		}, field.ErrorTypeRequired, "spec.nodeMeta.name"),
		Entry("a create with a name that is not a node name", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.Name = "Node_1"
		}, field.ErrorTypeInvalid, "spec.nodeMeta.name"),
		Entry("a create with a node name that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.Name = long(MaxNameLength + 1)
		}, field.ErrorTypeInvalid, "spec.nodeMeta.name"),
		Entry("a change of the nodeMeta", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta.UID = "another-uid"
		}, field.ErrorTypeForbidden, "spec.nodeMeta"),
		Entry("an update that removes the nodeMeta", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta = nil
		}, field.ErrorTypeForbidden, "spec.nodeMeta"),

		Entry("two entries of one type", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents = append(s.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceFailed})
		}, field.ErrorTypeDuplicate, "spec.incidents[2].type"),
		Entry("an unknown type", APIServer, nil, func(s *v1alpha1.IncidentSpec) { s.Incidents[1].Type = "RackFailed" },
			field.ErrorTypeNotSupported, "spec.incidents[1].type"),
		Entry("an entry that moves", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			slices.Reverse(s.Incidents)
		}, field.ErrorTypeForbidden, "spec.incidents[0]", "spec.incidents[1]"),
		Entry("an entry that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents = s.Incidents[:1]
		}, field.ErrorTypeForbidden, "spec.incidents[1]"),
		Entry("an entry that gets another selector", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Selector.Match = "node-2"
		}, field.ErrorTypeForbidden, "spec.incidents[1].selector"),

		Entry("a selector on a device entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Selector = nodeSelector()
		}, field.ErrorTypeForbidden, "spec.incidents[0].selector"),
		Entry("no selector on a node entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Selector = nil
		}, field.ErrorTypeRequired, "spec.incidents[1].selector"),
		Entry("a selector of a node group on a node entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Selector.Kind = v1alpha1.EntityKindNodeGroup
		}, field.ErrorTypeNotSupported, "spec.incidents[1].selector.kind"),

		Entry("a device impact with no entity", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = nil
		}, field.ErrorTypeRequired, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with the kind Node", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = nodeSelector()
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity.kind"),
		Entry("a device impact with no kind", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity.Kind = ""
		}, field.ErrorTypeRequired, "spec.incidents[0].impact[0].entity.kind"),
		Entry("a node impact with an entity", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Entity = gpu("gpu-0")
		}, field.ErrorTypeForbidden, "spec.incidents[1].impact[0].entity"),
		Entry("an impact with no agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Agent = ""
		}, field.ErrorTypeRequired, "spec.incidents[1].impact[0].agent"),

		Entry("a selector match that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Selector.Match = long(MaxLabelLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[1].selector.match"),
		Entry("an entity kind that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity.Kind = long(MaxTokenLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[0].impact[0].entity.kind"),
		Entry("an entity match that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity.Match = long(MaxLabelLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[0].impact[0].entity.match"),
		Entry("a reason that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Reason = long(MaxReasonLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[1].impact[0].reason"),
		Entry("an agent that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Agent = long(MaxNameLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[1].impact[0].agent"),
		Entry("too many steps", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].RecoveryLadder = slices.Repeat([]v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}, MaxSteps+1)
		}, field.ErrorTypeTooMany, "spec.incidents[1].impact[0].recoveryLadder"),
		Entry("an action that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].RecoveryLadder[0].Action = long(MaxTokenLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[1].impact[0].recoveryLadder[0].action"),

		Entry("an impact that moves", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = append([]v1alpha1.Impact{gpuImpact("gpu-1")}, s.Incidents[0].Impact...)
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact[0]"),
		Entry("an impact that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = nil
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact[0]"),
		Entry("an impact that gets another entity", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = gpu("gpu-1")
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact[0]"),
		Entry("an impact that gets another agent", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Agent = "another-health-check"
		}, field.ErrorTypeForbidden, "spec.incidents[1].impact[0]"),
		Entry("a reason that changes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].Reason = "GpuXidError"
		}, field.ErrorTypeForbidden, "spec.incidents[1].impact[0].reason"),
		Entry("a ladder that changes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[1].Impact[0].RecoveryLadder[0].Action = "REPLACE_VM"
		}, field.ErrorTypeForbidden, "spec.incidents[1].impact[0].recoveryLadder"),

		Entry("two open impacts of one entity, reason and agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = append(s.Incidents[0].Impact, gpuImpact("gpu-0"))
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact[1]"),
		Entry("two open impacts of the node with one reason and agent", APIServer, nil,
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[1].Impact = append(s.Incidents[1].Impact, nodeImpact("DeviceFellOffBus"))
			}, field.ErrorTypeForbidden, "spec.incidents[1].impact[1]"),

		Entry("9 impacts in all of the entries", APIServer, nil, addGPUs(7), field.ErrorTypeInvalid, "spec.incidents"),
	)

	It("accepts an entry of each type, and refuses a 7th entry", func() {
		group := &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNodeGroup, Match: "example.com/rack=1"}
		spec := validSpec()
		spec.Incidents = append(spec.Incidents,
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceDegraded},
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeDegraded, Selector: nodeSelector()},
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeGroupFailed, Selector: group},
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeGroupDegraded, Selector: group})
		Expect(ValidateIncidentSpec(spec, nil, APIServer)).To(BeEmpty())

		spec.Incidents = append(spec.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceDegraded})
		Expect(ValidateIncidentSpec(spec, nil, APIServer)).To(ConsistOf(
			And(HaveField("Type", field.ErrorTypeTooMany), HaveField("Field", "spec.incidents")),
			And(HaveField("Type", field.ErrorTypeDuplicate), HaveField("Field", "spec.incidents[6].type"))))
	})
})
