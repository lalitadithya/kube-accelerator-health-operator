package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// ConditionDrainComplete is the condition of a DrainRequest that the drain
// plugin sets to True when the pods have left the node.
const ConditionDrainComplete = "DrainComplete"

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Complete",type=string,JSONPath=`.status.conditions[?(@.type=="DrainComplete")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DrainRequest hands the drain of a node to a drain plugin, such as the Slinky
// drainer for the nodes of a Slurm cluster. The core creates one in its
// namespace when a DrainPolicy gives pods of the node the mode External, and
// waits until the plugin sets the condition DrainComplete to True. The plugin
// owns the status; the core does not change the spec after it creates the
// request.
//
// It is the DrainRequest of the custom drain of NVSentinel, which the Slinky
// drainer implements, moved to the API group of the pipeline. The core fills
// it from the Incident of the node, and no template configures it.
type DrainRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the drain that the core asks for.
	// +optional
	Spec DrainRequestSpec `json:"spec,omitempty"`

	// Status is the progress of the drain, which the plugin reports.
	// +optional
	Status DrainRequestStatus `json:"status,omitempty"`
}

// DrainRequestSpec is the drain that the core asks for, and the failure that
// causes it, for the plugin to report, for example as the reason of a Slurm
// drain.
type DrainRequestSpec struct {
	// NodeName is the node to drain.
	// +kubebuilder:validation:Required
	NodeName string `json:"nodeName"`

	// CheckName is the check that found the failure: the reason of the
	// failure in the Incident.
	// +optional
	CheckName string `json:"checkName,omitempty"`

	// RecommendedAction is the remediation that follows the drain: the action
	// of the first step of the recovery ladder of the Incident.
	// +optional
	RecommendedAction string `json:"recommendedAction,omitempty"`

	// ErrorCode are the error codes of the failure, when its reporter gave
	// them.
	// +optional
	ErrorCode []string `json:"errorCode,omitempty"`

	// HealthEventID identifies the failure: the name of the Incident.
	// +optional
	HealthEventID string `json:"healthEventID,omitempty"`

	// EntitiesImpacted are the entities that the failure impacts: the
	// selectors of the impacts of the Incident.
	// +optional
	EntitiesImpacted []EntityImpacted `json:"entitiesImpacted,omitempty"`

	// Metadata is more data about the failure, as key and value pairs.
	// +optional
	Metadata map[string]string `json:"metadata,omitempty"`

	// Reason describes the failure: the message of the failure in the
	// Incident.
	// +optional
	Reason string `json:"reason,omitempty"`

	// PodsToDrain are the pods that the plugin drains, by namespace: the pods
	// that the DrainPolicy gives the mode External.
	// +optional
	PodsToDrain map[string][]string `json:"podsToDrain,omitempty"`
}

// EntityImpacted is one entity that a failure impacts.
type EntityImpacted struct {
	// Type is the kind of the entity, such as GPU or Node.
	// +optional
	Type string `json:"type,omitempty"`

	// Value identifies the entity of its kind, such as the PCI address of a
	// GPU or the name of a node.
	// +optional
	Value string `json:"value,omitempty"`
}

// DrainRequestStatus is the progress of a drain, which the plugin reports.
type DrainRequestStatus struct {
	// Conditions report the progress of the drain. The plugin sets
	// DrainComplete to True when the pods have left the node.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true

// DrainRequestList is a list of DrainRequests.
type DrainRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []DrainRequest `json:"items"`
}
