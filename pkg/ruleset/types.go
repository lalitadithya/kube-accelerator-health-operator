package ruleset

import (
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// Input is what the rules read: an Incident rule reads Entry, a Node rule reads Node, and a Pod rule reads Pod.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Input
type Input struct {
	// Entry is the entry of an Incident that an Incident rule reads.
	Entry *incidentv1alpha1.IncidentEntry
	// Node is the Node that a Node rule reads.
	Node *corev1.Node
	// ResourceSlices are the ResourceSlices of Node, which a Node rule with the functions of the criteria reads.
	ResourceSlices []resourcev1.ResourceSlice
	// Pod is the pod that a Pod rule reads.
	Pod *corev1.Pod

	// AnyNode makes each Node rule match when Node is nil.
	AnyNode bool

	// AnyEntry makes each Incident rule match when Entry is nil.
	AnyEntry bool

	// TypeOnly makes each Incident rule read only the type of Entry and a set selector, and match when it needs more.
	TypeOnly bool
}

// labelRuleSet is the label of the rule set in the metrics of the rule sets.
const labelRuleSet = "rule_set"

// RuleSet is the part of a rule set that is the same in every stage.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet
type RuleSet struct {
	// Name is the name of the rule set.
	Name string
	// Priority is the priority of the rule set: a higher priority comes first.
	Priority int
	// Match is the match list of the rule set.
	Match incidentv1alpha1.Match
	// CriteriaFunctions gives the Node rules of the rule set the functions of celrule.CriteriaOptions.
	CriteriaFunctions bool
}

// Item is one rule set as a stage stores it.
// NVSentinel: commons/pkg/ruleset/ruleset.go: Entry
type Item interface {
	// Common returns the fields that every rule set has.
	Common() RuleSet
}
