package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Config

// +kubebuilder:object:root=true

// OverrideConfiguration is the file of the override rules of the incident service, and no custom resource.
type OverrideConfiguration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec holds the override rules.
	// +required
	Spec OverrideConfigurationSpec `json:"spec"`
}

// OverrideConfigurationSpec holds the override rules.
type OverrideConfigurationSpec struct {
	// Rules are the override rules, in order: the first rule that matches an incident overrides it.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +required
	Rules []OverrideRule `json:"rules"`
}

// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Rule

// OverrideRule is a named CEL expression that matches an incident of a call, and the fields that the rule sets in it.
type OverrideRule struct {
	// Name identifies the rule in the logs and in the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// When is a CEL expression that returns a bool, and reads the variable `report`.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	When string `json:"when"`

	// Override holds the fields that the rule sets in an incident that it matches.
	// +required
	Override IncidentOverride `json:"override"`
}

// NVSentinel: platform-connectors/pkg/transformers/overrides/config.go: Override

// IncidentOverride holds the fields that a rule sets in an incident, at least one.
type IncidentOverride struct {
	// Status is the status of the incident.
	// +optional
	Status ReportStatus `json:"status,omitempty"`

	// RecoveryLadder is the recovery ladder of the incident, the preferred step first.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`
}
