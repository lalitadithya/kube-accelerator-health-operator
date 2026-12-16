package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RemediationPolicy decides which drained nodes the core remediates, and the
// validation tests that a node passes before it returns to service. It holds
// the configuration of the fault-remediation of NVSentinel, and of the
// post-remediation validation of its fault-quarantine.
//
// Among the rules of every RemediationPolicy, the rule with the highest
// priority that matches decides. For equal priorities, the first rule by the
// name of its policy and its place in the policy wins. When no rule matches,
// the core does not remediate the node: it stays quarantined.
//
// The core remediates with the recovery ladder of the Incident. It creates one
// RemediationRequest for each attempt, one step of the ladder at a time, and
// at most one at a time for an entity. After a failure, a refusal or a
// timeout, it tries the next step, and when no step is left, it stops and
// reports. The tests of every rule that matches a failure of the node, also of
// a rule that does not decide, run after the failures are resolved.
type RemediationPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules.
	// +optional
	Spec RemediationPolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy.
	// +optional
	Status PolicyStatus `json:"status,omitempty"`
}

// RemediationPolicySpec is the rules of a RemediationPolicy.
type RemediationPolicySpec struct {
	// Rules decide the remediation of a node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []RemediationRule `json:"rules,omitempty"`
}

// RemediationRule decides the remediation of the failures that it matches.
// +kubebuilder:validation:XValidation:rule="self.remediate || !has(self.parameters)",message="parameters need remediate: true"
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
type RemediationRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority orders the rules: the rule with the highest priority that
	// matches wins.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the failures of the rule. It can read the Incident and the
	// Node.
	// +required
	Match Match `json:"match"`

	// Remediate is false to stop the remediation, for example to hold a node
	// for an investigation. The core then creates no RemediationRequest, and
	// the node stays quarantined until its Incident is resolved or an operator
	// lifts the quarantine.
	// +kubebuilder:default=true
	// +optional
	Remediate *bool `json:"remediate,omitempty"`

	// Tests are the ValidationTests that the node passes before it returns to
	// service, when the rule matches one of its failures. The quarantine
	// keeps the tests of every rule that matches a failure of the quarantine,
	// also of a rule that does not decide the remediation. When the failures
	// of the node are resolved after a drain of the whole node, the core runs
	// the tests in one ValidationRequest, with the trigger Revalidation. A
	// node with no test gets no ValidationRequest.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Tests []ValidationTestReference `json:"tests,omitempty"`

	// Parameters are passed as they are to the remediation plugin, in the
	// RemediationRequest.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// ValidationTestReference names a ValidationTest.
type ValidationTestReference struct {
	// Name is the name of the ValidationTest.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +required
	Name string `json:"name"`
}

// +kubebuilder:object:root=true

// RemediationPolicyList is a list of RemediationPolicies.
type RemediationPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []RemediationPolicy `json:"items"`
}
