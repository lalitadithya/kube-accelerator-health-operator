package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: ValidationRequest

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=vr
// +kubebuilder:printcolumn:name="Trigger",type=string,JSONPath=`.spec.trigger`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ValidationRequest runs validation tests on nodes and node groups, and records their outcome.
type ValidationRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the tests and their targets.
	// +required
	Spec ValidationRequestSpec `json:"spec"`

	// Status is the progress and the outcome of the tests.
	// +optional
	Status ValidationRequestStatus `json:"status,omitempty"`
}
