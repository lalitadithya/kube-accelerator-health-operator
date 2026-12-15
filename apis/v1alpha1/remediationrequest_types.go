package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The conditions of a RemediationRequest, which the remediation plugin sets.
const (
	// ConditionAccepted is True when a remediation plugin accepted the
	// request, and False when it refused it.
	ConditionAccepted = "Accepted"
	// ConditionSucceeded is True when the action succeeded, and False when it
	// failed. An admin, or a system outside the pipeline that repaired the
	// entity, can also set it.
	ConditionSucceeded = "Succeeded"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Entity",type=string,JSONPath=`.spec.impactSelector.match`
// +kubebuilder:printcolumn:name="Action",type=string,JSONPath=`.spec.recoveryAction`
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Succeeded",type=string,JSONPath=`.status.conditions[?(@.type=="Succeeded")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RemediationRequest is one remediation attempt on an entity. The remediation
// stage creates one for each attempt, with one recovery action, and owns it
// with the Incident of the entity. A remediation plugin that supports the
// action accepts the request, performs the action, and reports the result in
// the conditions Accepted and Succeeded. Several remediation plugins can run
// in one cluster, and only one accepts a request. The plugin owns the status;
// nobody changes the spec after the core creates the request.
//
// It replaces the maintenance custom resources of the fault-remediation of
// NVSentinel, such as the RebootNode of janitor, which templates configure:
// the core fills the request from the Incident and the RemediationPolicies.
type RemediationRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the remediation that the core asks for.
	// +required
	Spec RemediationRequestSpec `json:"spec"`

	// Status is the progress of the remediation, which the plugin reports.
	// +optional
	Status RemediationRequestStatus `json:"status,omitempty"`
}

// RemediationRequestSpec is the remediation that the core asks for.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
type RemediationRequestSpec struct {
	// ImpactSelector selects the entity to remediate. The core remediates
	// only nodes yet: the kind Node, and the name of the node.
	// +required
	ImpactSelector EntitySelector `json:"impactSelector"`

	// RecoveryAction is the action to perform on the entity, a step of the
	// recovery ladder of the Incident, such as REBOOT.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	RecoveryAction string `json:"recoveryAction"`

	// Parameters are passed as they are to the remediation plugin: the
	// parameters of the rule of the RemediationPolicies that decided the
	// remediation.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// RemediationRequestStatus is the progress of a remediation, which the
// remediation plugin reports.
type RemediationRequestStatus struct {
	// Conditions are Accepted and Succeeded. A request that the plugin
	// refuses, or whose action fails, ends the remediation of the entity.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true

// RemediationRequestList is a list of RemediationRequests.
type RemediationRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []RemediationRequest `json:"items"`
}
