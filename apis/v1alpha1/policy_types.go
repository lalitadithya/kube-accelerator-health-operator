package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RuleKind is the kind of object that a rule reads.
// +kubebuilder:validation:Enum=Incident;Node;Pod
type RuleKind string

// NVSentinel: commons/pkg/ruleset/ruleset.go: KindHealthEvent
const (
	// RuleKindIncident is a rule that reads one open failure of the Incident
	// as the variable `incident`, with its type, status, message and impact.
	// An open failure is an entry of `spec.incidents` with the status True.
	// The rule matches when it matches one of the open failures.
	RuleKindIncident RuleKind = "Incident"
	// RuleKindNode is a rule that reads the Node of the Incident as the
	// variable `node`, with its metadata and its spec. The rule cannot read
	// the status of the Node: this keeps the Node cache of the core small.
	RuleKindNode RuleKind = "Node"
	// RuleKindPod is a rule that reads the pod of a workload as the variable
	// `pod`, with its metadata and its spec. Only the Preflight and the
	// Postflight rules of a LifecyclePolicy read pods.
	RuleKindPod RuleKind = "Pod"
)

// NVSentinel: commons/pkg/ruleset/ruleset.go: Rule

// Rule is one condition of a policy rule, as a CEL expression.
// +kubebuilder:validation:XValidation:rule="!has(self.__namespace__) || self.kind == 'Pod'",message="namespace applies only to Pod rules"
//
//nolint:lll // kubebuilder marker must stay on one line
type Rule struct {
	// Kind is the kind of object that the expression reads.
	// +required
	Kind RuleKind `json:"kind"`

	// Expression is a CEL expression that returns a bool, such as
	// `incident.type == 'NodeFailed'`. An expression that reads a label or a
	// field that does not exist fails. Test for it first, such as with
	// `'example.com/pool' in node.metadata.labels`.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Expression string `json:"expression"`

	// Namespace is a glob pattern of the namespaces of the pods that a Pod
	// rule reads, such as `team-*`. With no namespace, the rule reads the pods
	// of all the namespaces.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Namespace string `json:"namespace,omitempty"`
}

// NVSentinel: commons/pkg/ruleset/ruleset.go: Match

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

// ValidationTestReference names a ValidationTest.
type ValidationTestReference struct {
	// Name is the name of the ValidationTest.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
}

// PolicyStatus is the state of a policy.
type PolicyStatus struct {
	// Conditions report the state of the policy.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
