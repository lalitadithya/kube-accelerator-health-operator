package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RuleKind is the kind of object that a rule reads.
// +kubebuilder:validation:Enum=Incident;Node
type RuleKind string

const (
	// RuleKindIncident is a rule that reads one failure of the Incident as the
	// variable incident: an entry of its spec.incidents, with its type,
	// status, message and impact. The rule matches when it matches one of the
	// failures of the Incident.
	RuleKindIncident RuleKind = "Incident"
	// RuleKindNode is a rule that reads the Node of the Incident as the
	// variable node, with its metadata and spec. The status of the Node is not
	// available, so that the core keeps a small cache of the Nodes.
	RuleKindNode RuleKind = "Node"
)

// Rule is one condition of a policy rule, as a CEL expression.
type Rule struct {
	// Kind is the kind of object that the expression reads.
	// +required
	Kind RuleKind `json:"kind"`

	// Expression is a CEL expression that returns a bool, for example
	// incident.type == 'NodeFailed'. A rule that reads a missing label or
	// field fails, so test for it first, for example
	// 'example.com/pool' in node.metadata.labels.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Expression string `json:"expression"`
}

// Match is the condition of a policy rule: all of its rules, or any of them.
// +kubebuilder:validation:XValidation:rule="has(self.all) != has(self.any)",message="set exactly one of all and any"
type Match struct {
	// All matches when every rule matches.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	All []Rule `json:"all,omitempty"`

	// Any matches when one of the rules matches.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Any []Rule `json:"any,omitempty"`
}

// PolicyStatus is the state of a policy.
type PolicyStatus struct {
	// Conditions report the state of the policy. Accepted is True when the
	// core uses the policy, and False when one of its expressions does not
	// compile or does not return a bool.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// The condition types of the policies.
const (
	// ConditionAccepted reports whether the core uses a policy.
	ConditionAccepted = "Accepted"
	// ConditionCircuitBreakerTripped reports whether a circuit breaker of a
	// QuarantinePolicy tripped.
	ConditionCircuitBreakerTripped = "CircuitBreakerTripped"
)

// The reasons of the conditions of the policies.
const (
	// ReasonAccepted is the reason of Accepted when the core uses the policy.
	ReasonAccepted = "Accepted"
	// ReasonInvalidRule is the reason of Accepted when an expression of the
	// policy does not compile or does not return a bool.
	ReasonInvalidRule = "InvalidRule"
	// ReasonTripped is the reason of CircuitBreakerTripped when a circuit
	// breaker of the policy tripped.
	ReasonTripped = "Tripped"
	// ReasonClosed is the reason of CircuitBreakerTripped when no circuit
	// breaker of the policy tripped.
	ReasonClosed = "Closed"
)
