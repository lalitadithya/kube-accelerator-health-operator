package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The conditions of a RemediationRequest, which the remediation plugin sets.
const (
	// ConditionAccepted is True when a remediation plugin accepted the
	// request, and False when it refused the request.
	ConditionAccepted = "Accepted"
	// ConditionSucceeded is True when the action succeeded, and False when it
	// failed. A cluster admin, or a system outside the pipeline that repaired
	// the entity, can also set it.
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

// RemediationRequest is one remediation attempt on an entity, with one
// recovery action. The remediation stage creates it, and the Incident of the
// entity owns it. A remediation plugin that supports the action accepts the
// request, does the action, and reports the result in the conditions Accepted
// and Succeeded. More than one plugin can run in a cluster, but only one
// accepts a request. The plugin owns the status. Nobody can change the spec.
//
// It replaces the maintenance resources of fault-remediation of NVSentinel,
// such as the RebootNode of janitor. The core fills it from the Incident and
// the PipelinePolicies, with no template. With tracing, the annotation
// accelerator-health.node.x-k8s.io/traceparent holds the trace context of the
// pass that created the request (see TraceparentAnnotation).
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
	// ImpactSelector selects the entity to remediate: a node, or a device of
	// the node. The core does not remediate node groups yet.
	// +required
	ImpactSelector EntitySelector `json:"impactSelector"`

	// RecoveryAction is the action to do on the entity: a step of the
	// recovery ladder of the Incident, such as REBOOT.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=64
	// +required
	RecoveryAction string `json:"recoveryAction"`

	// Parameters are the parameters of the remediation section of the rule
	// that decided the remediation. They go to the plugin with no change.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// RemediationRequestStatus is the progress of a remediation, which the
// remediation plugin reports.
type RemediationRequestStatus struct {
	// Conditions are Accepted and Succeeded. When the plugin refuses the
	// request, or the action fails, the remediation of the entity ends.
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
