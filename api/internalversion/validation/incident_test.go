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

// The agents of the specs: the service accounts of their tokens.
const (
	// gpuMonitor is the agent that reports the GPUs.
	gpuMonitor = "system:serviceaccount:monitors:gpu-monitor"
	// healthCheck is the agent that reports the node.
	healthCheck = "system:serviceaccount:monitors:health-check"
)

// nodeSelector returns the selector of the node of the Incident.
func nodeSelector() *v1alpha1.EntitySelector {
	return &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: incidentNode}
}

// gpuImpact returns an open impact of the GPU with the ID, as the GPU monitor reports it with validation tests.
func gpuImpact(id string) v1alpha1.Impact {
	return v1alpha1.Impact{Entity: "gpu/" + id, Reason: gpuMonitor + "/GpuXidError", AutoResolveOnValidation: true,
		ValidationTests: []string{"dcgm-diag"},
		RecoveryLadder:  []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}}}
}

// nodeImpact returns an open impact of the node with the reason, as the health check reports it.
func nodeImpact(reason string) v1alpha1.Impact {
	return v1alpha1.Impact{Reason: healthCheck + "/" + reason,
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

// keep is the change of a write that keeps the spec.
func keep(*v1alpha1.IncidentSpec) {}

// pause sets responsePaused.
func pause(spec *v1alpha1.IncidentSpec) {
	spec.ResponsePaused = true
}

// resolveGPU resolves the impact of the GPU gpu-0, which has autoResolveOnValidation.
func resolveGPU(spec *v1alpha1.IncidentSpec) {
	spec.Incidents[0].Impact[0].Resolved = true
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
		Entry("a create of the empty Incident: the four entries with no impacts", APIServer, nil,
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact, s.Incidents[2].Impact = nil, nil
			}),
		Entry("a write by the API server that keeps the spec", APIServer, validSpec(), keep),
		Entry("a user that sets responsePaused", User, validSpec(), pause),
		Entry("a user that clears responsePaused", User, edited(pause), func(s *v1alpha1.IncidentSpec) {
			s.ResponsePaused = false
		}),
		Entry("a user write that keeps the spec, such as a change of the metadata", User, validSpec(), keep),

		Entry("a first nodeMeta on an Incident that has none", APIServer, edited(func(s *v1alpha1.IncidentSpec) {
			s.NodeMeta = nil
		}), func(s *v1alpha1.IncidentSpec) { s.NodeMeta = &v1alpha1.NodeMeta{Name: incidentNode, UID: "node-uid"} }),
		Entry("a new impact of a new reason of an entity, and of the node", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				other := gpuImpact("gpu-0")
				other.Reason = gpuMonitor + "/GpuDoubleBitEccError"
				s.Incidents[0].Impact = append(s.Incidents[0].Impact, other)
				s.Incidents[3].Impact = append(s.Incidents[3].Impact, nodeImpact("NicLinkDown"))
			}),
		Entry("an impact of one entity and reason name from another agent: another key", APIServer, nil,
			func(s *v1alpha1.IncidentSpec) {
				other := gpuImpact("gpu-0")
				other.Reason = "system:serviceaccount:monitors:dcgm-monitor/GpuXidError"
				s.Incidents[0].Impact = append(s.Incidents[0].Impact, other)
			}),
		Entry("a new ladder of an impact, in place", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].RecoveryLadder = []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
				Action: "REPLACE_VM"}}
		}),
		Entry("a new impact before the old impact: the keys match the impacts", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact = append([]v1alpha1.Impact{gpuImpact("gpu-1")}, s.Incidents[0].Impact...)
			}),
		Entry("the entries in another order: the types match the entries", APIServer, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				slices.Reverse(s.Incidents)
			}),

		Entry("an impact that resolves", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Resolved = true
		}),
		Entry("a resolved impact that opens again", APIServer, edited(resolveGPU), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Resolved = false
		}),
		Entry("8 impacts in all of the entries", APIServer, nil, addGPUs(6)),

		Entry("the incident controller that resolves an impact with autoResolveOnValidation", IncidentController,
			validSpec(), resolveGPU),
		Entry("the incident controller that resolves two impacts with autoResolveOnValidation", IncidentController,
			edited(addGPUs(1)), func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact[0].Resolved, s.Incidents[0].Impact[1].Resolved = true, true
			}),
		Entry("an incident controller write that keeps the spec", IncidentController, validSpec(), keep),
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
		Entry("a user that resolves an impact", User, validSpec(), resolveGPU, field.ErrorTypeForbidden, "spec"),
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

		Entry("the incident controller that creates an Incident", IncidentController, nil, keep,
			field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that resolves an impact with no autoResolveOnValidation", IncidentController,
			validSpec(), func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[0].Resolved = true
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that opens a resolved impact again", IncidentController, edited(resolveGPU),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[0].Impact[0].Resolved = false
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that resolves an impact and changes its ladder", IncidentController,
			validSpec(), func(s *v1alpha1.IncidentSpec) {
				resolveGPU(s)
				s.Incidents[0].Impact[0].RecoveryLadder = nil
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that sets autoResolveOnValidation", IncidentController, validSpec(),
			func(s *v1alpha1.IncidentSpec) {
				s.Incidents[2].Impact[0].AutoResolveOnValidation = true
			}, field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that adds an impact", IncidentController, validSpec(), addGPUs(1),
			field.ErrorTypeForbidden, "spec"),
		Entry("the incident controller that sets responsePaused", IncidentController, validSpec(), pause,
			field.ErrorTypeForbidden, "spec"),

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
		}, field.ErrorTypeDuplicate, "spec.incidents[4].type"),
		Entry("an unknown type", APIServer, nil, func(s *v1alpha1.IncidentSpec) { s.Incidents[2].Type = "RackFailed" },
			field.ErrorTypeNotSupported, "spec.incidents[2].type"),
		Entry("an entry that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents = s.Incidents[:3]
		}, field.ErrorTypeForbidden, "spec.incidents"),
		Entry("an entry that gets another selector", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Selector.Match = "node-2"
		}, field.ErrorTypeForbidden, "spec.incidents[2].selector"),

		Entry("a selector on a device entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Selector = nodeSelector()
		}, field.ErrorTypeForbidden, "spec.incidents[0].selector"),
		Entry("no selector on a node entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Selector = nil
		}, field.ErrorTypeRequired, "spec.incidents[2].selector"),
		Entry("a selector of a node group on a node entry", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Selector.Kind = v1alpha1.EntityKindNodeGroup
		}, field.ErrorTypeNotSupported, "spec.incidents[2].selector.kind"),
		Entry("a selector match that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Selector.Match = long(MaxLabelLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[2].selector.match"),

		Entry("a device impact with no entity", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = ""
		}, field.ErrorTypeRequired, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with an entity that has no kind", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "gpu-0"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with an empty kind", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "/gpu-0"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with an empty match", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "gpu/"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with the kind Node", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = v1alpha1.EntityKindNode + "/" + incidentNode
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with a kind that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = long(MaxTokenLength+1) + "/gpu-0"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with a kind in upper case", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "GPU/gpu-0"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with a kind that has a digit", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "gpu2/gpu-0"
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a device impact with a match that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "gpu/" + long(MaxLabelLength+1)
		}, field.ErrorTypeInvalid, "spec.incidents[0].impact[0].entity"),
		Entry("a node impact with an entity", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Entity = "gpu/gpu-0"
		}, field.ErrorTypeForbidden, "spec.incidents[2].impact[0].entity"),

		Entry("a reason with no agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = "DeviceFellOffBus"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("a reason with an empty agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = "/DeviceFellOffBus"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("a reason with no name after the agent", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = healthCheck + "/"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("a reason name that is not PascalCase", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = healthCheck + "/device-fell-off-bus"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("a reason name with a slash", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = healthCheck + "/Device/FellOffBus"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("a reason name that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = healthCheck + "/A" + long(MaxReasonLength)
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("an agent that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = long(MaxAgentLength+1) + "/DeviceFellOffBus"
		}, field.ErrorTypeInvalid, "spec.incidents[2].impact[0].reason"),
		Entry("too many steps", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].RecoveryLadder = slices.Repeat([]v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}}, MaxSteps+1)
		}, field.ErrorTypeTooMany, "spec.incidents[2].impact[0].recoveryLadder"),
		Entry("an action that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].RecoveryLadder[0].Action = long(MaxTokenLength + 1)
		}, field.ErrorTypeTooLong, "spec.incidents[2].impact[0].recoveryLadder[0].action"),
		Entry("too many validation tests", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].ValidationTests = slices.Repeat([]string{"dcgm-diag"}, MaxTests+1)
		}, field.ErrorTypeTooMany, "spec.incidents[0].impact[0].validationTests"),
		Entry("a validation test with no name", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].ValidationTests = []string{""}
		}, field.ErrorTypeRequired, "spec.incidents[0].impact[0].validationTests[0]"),
		Entry("a validation test name that is too long", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].ValidationTests = []string{long(MaxNameLength + 1)}
		}, field.ErrorTypeTooLong, "spec.incidents[0].impact[0].validationTests[0]"),

		Entry("an impact that goes", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = nil
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact"),
		Entry("an impact that gets another entity", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact[0].Entity = "gpu/gpu-1"
		}, field.ErrorTypeForbidden, "spec.incidents[0].impact"),
		Entry("an impact that gets another reason", APIServer, validSpec(), func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact[0].Reason = healthCheck + "/NicLinkDown"
		}, field.ErrorTypeForbidden, "spec.incidents[2].impact"),
		Entry("two impacts of one entity and reason", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[0].Impact = append(s.Incidents[0].Impact, gpuImpact("gpu-0"))
		}, field.ErrorTypeDuplicate, "spec.incidents[0].impact[1]"),
		Entry("two impacts of the node with one reason", APIServer, nil, func(s *v1alpha1.IncidentSpec) {
			s.Incidents[2].Impact = append(s.Incidents[2].Impact, nodeImpact("DeviceFellOffBus"))
		}, field.ErrorTypeDuplicate, "spec.incidents[2].impact[1]"),

		Entry("9 impacts in all of the entries", APIServer, nil, addGPUs(7), field.ErrorTypeInvalid, "spec.incidents"),
	)

	It("accepts an entry of each type, and refuses a 7th entry", func() {
		group := &v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNodeGroup, Match: "example.com/rack=1"}
		spec := validSpec()
		spec.Incidents = append(spec.Incidents,
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeGroupFailed, Selector: group},
			v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeGroupDegraded, Selector: group})
		Expect(ValidateIncidentSpec(spec, nil, APIServer)).To(BeEmpty())

		spec.Incidents = append(spec.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeDeviceDegraded})
		Expect(ValidateIncidentSpec(spec, nil, APIServer)).To(ConsistOf(
			And(HaveField("Type", field.ErrorTypeTooMany), HaveField("Field", "spec.incidents")),
			And(HaveField("Type", field.ErrorTypeDuplicate), HaveField("Field", "spec.incidents[6].type"))))
	})

	It("splits an entity at its first slash, so that a match can have a slash", func() {
		nic := v1alpha1.EntitySelector{Kind: "nic", Match: "pci/0000:3b:00.0"}

		selector, ok := v1alpha1.SelectorOf(v1alpha1.EntityOf(nic))
		Expect(ok).To(BeTrue())
		Expect(selector).To(Equal(nic))
	})
})
