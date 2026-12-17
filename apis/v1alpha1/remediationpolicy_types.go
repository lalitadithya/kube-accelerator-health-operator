package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RemediationPolicy decides which drained nodes the core remediates, and the
// tests that a node passes before it returns to service.
//
// Of the rules of all the RemediationPolicies, the rule with the highest
// priority that matches decides. For equal priorities, the first rule wins, in
// the order of the policy names and of the rules in each policy. When no rule
// matches, the core does not remediate the node, and the node stays
// quarantined.
//
// The core remediates with the recovery ladder of the Incident, one request
// at a time for an entity. It runs only the first step of the ladder yet: a
// refusal or a failure of the RemediationRequest ends the remediation. The
// revalidation stage reads only the tests of the rules. The tests of all the
// rules that match a failure of the node run after the failures are resolved.
// This includes the rules that do not decide.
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

// NVSentinel: fault-remediation/pkg/config/config.go: TomlConfig
// NVSentinel: fault-quarantine/pkg/config/config.go: ValidationConfig

// RemediationPolicySpec is the rules of a RemediationPolicy.
type RemediationPolicySpec struct {
	// Rules decide the remediation of a node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []RemediationRule `json:"rules,omitempty"`
}

// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
// NVSentinel: fault-quarantine/pkg/config/config.go: ValidationRuleSet

// RemediationRule decides the remediation of the failures that it matches.
// +kubebuilder:validation:XValidation:rule="self.remediate || !has(self.parameters)",message="parameters need remediate: true"
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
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

	// Remediate is false to stop the remediation, for example to keep a node
	// for an investigation. The core then creates no RemediationRequest. The
	// node stays quarantined until its Incident is resolved, or until a
	// cluster admin removes the quarantine. The default is true.
	// +kubebuilder:default=true
	// +optional
	Remediate *bool `json:"remediate,omitempty"`

	// Tests are the ValidationTests that the node passes before it returns to
	// service, when the rule matches one of its failures. The revalidation
	// stage keeps the tests of all the rules that match an open failure while
	// the quarantine holds the node. This includes the rules that do not
	// decide. When the failures are resolved after a drain of the whole node,
	// it runs the tests in one ValidationRequest, with the trigger
	// Revalidation. A node with no test gets no ValidationRequest. The
	// remediation stage does not read the tests.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Tests []ValidationTestReference `json:"tests,omitempty"`

	// Parameters go to the remediation plugin with no change, in the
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
