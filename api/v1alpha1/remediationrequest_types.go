package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The conditions of a RemediationRequest that the remediation plugin sets.
const (
	// ConditionAccepted is True when a remediation plugin accepted the request, and False when it refused the request.
	ConditionAccepted = "Accepted"
	// ConditionSucceeded is True when the action succeeded, and False when it failed.
	ConditionSucceeded = "Succeeded"
)

// The condition of a RemediationRequest that the remediation controller sets, and its reasons.
const (
	// ConditionCoolOff is True when the impacts of the entity resolved in the cool-down after its success, else False.
	ConditionCoolOff = "CoolOff"
	// ReasonCoolOffSuccess is the reason of CoolOff when it is True: the impacts of the entity resolved in the cool-down.
	ReasonCoolOffSuccess = "CoolOffSuccess"
	// ReasonCoolOffFailure is the reason of CoolOff when it is False: an impact stayed unresolved after the cool-down.
	ReasonCoolOffFailure = "CoolOffFailure"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Entity",type=string,JSONPath=`.spec.impactSelector.match`
// +kubebuilder:printcolumn:name="Action",type=string,JSONPath=`.spec.recoveryAction`
// +kubebuilder:printcolumn:name="Accepted",type=string,JSONPath=`.status.conditions[?(@.type=="Accepted")].status`
// +kubebuilder:printcolumn:name="Succeeded",type=string,JSONPath=`.status.conditions[?(@.type=="Succeeded")].status`
// +kubebuilder:printcolumn:name="CoolOff",type=string,JSONPath=`.status.conditions[?(@.type=="CoolOff")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// RemediationRequest is one remediation attempt on an entity, with one recovery action.
type RemediationRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the remediation that the core asks for.
	// +required
	Spec RemediationRequestSpec `json:"spec"`

	// Status is the progress of the remediation, which the plugin reports, and the result of its cool-down.
	// +optional
	Status RemediationRequestStatus `json:"status,omitempty"`
}

// RemediationRequestSpec is the remediation that the core asks for.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
type RemediationRequestSpec struct {
	// IncidentRef is the Incident of the remediation: the group that serves the Incidents, the kind Incident, the name.
	// +required
	IncidentRef corev1.TypedObjectReference `json:"incidentRef"`

	// ImpactSelector selects the entity to remediate: a node, or a device of the node.
	// +required
	ImpactSelector EntitySelector `json:"impactSelector"`

	// RecoveryAction is the action to do on the entity: a step of the recovery ladder of the Incident, such as REBOOT.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	RecoveryAction string `json:"recoveryAction"`

	// Parameters are the parameters of the remediation policy of the rule that decided the remediation.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// RemediationRequestStatus is the progress of a remediation, which the plugin reports, and the result of its cool-down.
type RemediationRequestStatus struct {
	// Conditions are Accepted and Succeeded, which the plugin sets, and CoolOff, which the remediation controller sets.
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

	// Items are the RemediationRequests.
	Items []RemediationRequest `json:"items"`
}
