package celrule

import (
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// ruleEntry is a failure as an Incident rule reads it: the fields of the failure under their JSON names.
type ruleEntry struct {
	// Type is the type of the failure.
	Type v1alpha1.IncidentType `json:"type"`
	// Selector is the node or the node group of a node or a node-group failure.
	Selector *v1alpha1.EntitySelector `json:"selector"`
	// Impact are the impacts of the failure.
	Impact []ruleImpact `json:"impact"`
}

// ruleImpact is an impact as an Incident rule reads it: the entity as kind and match, the agent apart from the reason.
type ruleImpact struct {
	// Entity is the device of a device failure, or nil for another failure.
	Entity *v1alpha1.EntitySelector `json:"entity"`
	// Reason is the PascalCase reason, with no agent.
	Reason string `json:"reason"`
	// Agent is the agent of the reason.
	Agent string `json:"agent"`
	// RecoveryLadder is the recovery steps that the agent suggests now.
	RecoveryLadder []v1alpha1.RecoveryStep `json:"recoveryLadder"`
	// Resolved is true after the end of the fault.
	Resolved bool `json:"resolved"`
	// AutoResolveOnValidation is true for a fault that the passed validation resolves.
	AutoResolveOnValidation bool `json:"autoResolveOnValidation"`
	// ValidationTests are the names of the ValidationTests that the agent asks for.
	ValidationTests []string `json:"validationTests"`
}

// ruleView returns the failure of entry as a rule reads it, with an empty list for an entry with no impacts.
func ruleView(entry *v1alpha1.IncidentEntry) *ruleEntry {
	view := &ruleEntry{Type: entry.Type, Selector: entry.Selector, Impact: []ruleImpact{}}

	for _, impact := range entry.Impact {
		item := ruleImpact{Reason: impact.Reason, RecoveryLadder: impact.RecoveryLadder, Resolved: impact.Resolved,
			AutoResolveOnValidation: impact.AutoResolveOnValidation, ValidationTests: impact.ValidationTests}

		if device, ok := v1alpha1.SelectorOf(impact.Entity); ok {
			item.Entity = &device
		}

		if agent, reason, ok := v1alpha1.SplitReason(impact.Reason); ok {
			item.Agent, item.Reason = agent, reason
		}

		view.Impact = append(view.Impact, item)
	}

	return view
}
