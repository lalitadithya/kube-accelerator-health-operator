package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ValidationConfiguration

// +kubebuilder:object:root=true

// ReadinessConfiguration is the file of the readiness criteria of the new nodes, and no custom resource.
type ReadinessConfiguration struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec holds the readiness criteria.
	// +required
	Spec ReadinessConfigurationSpec `json:"spec"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ValidationConfigurationSpec

// ReadinessConfigurationSpec holds the readiness criteria.
type ReadinessConfigurationSpec struct {
	// Criteria are the criteria that each node of a NewNode request must meet before a test starts on it.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Criteria []ReadinessCriterion `json:"criteria,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: CriteriaSpec

// ReadinessCriterion is a named CEL expression that a node must meet before a test starts on it.
type ReadinessCriterion struct {
	// Name identifies the criterion in the logs and in the conditions.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Expression is a CEL expression that returns a bool, and reads the variables `node` and `resourceSlices`.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Expression string `json:"expression"`
}
