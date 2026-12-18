package v1alpha1

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: plugins/slinky-drainer/pkg/controller/drainrequest_controller.go: drainCompleteConditionType

// ConditionDrainComplete is the condition of a DrainRequest that the drain
// plugin sets to True after the pods leave the node.
const ConditionDrainComplete = "DrainComplete"

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequest

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Complete",type=string,JSONPath=`.status.conditions[?(@.type=="DrainComplete")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DrainRequest gives the drain of a node to a drain plugin, such as the Slinky
// drainer for the nodes of a Slurm cluster. The core creates one in its
// namespace when the drain section of a PipelinePolicy rule gives the mode
// External to pods of the node. It then waits until the plugin sets the
// condition DrainComplete to True. The plugin owns the status. The core does
// not change the spec after it creates the request.
//
// The core fills it from the Incident, with no template. The core does not
// support the mode External yet.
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

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequestSpec

// DrainRequestSpec is the drain that the core asks for, and the failure that
// causes it. The plugin can report the failure, such as in the reason of a
// Slurm drain.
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
	// that the drain section gives the mode External.
	// +optional
	PodsToDrain map[string][]string `json:"podsToDrain,omitempty"`
}

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: EntityImpacted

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

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequestStatus

// DrainRequestStatus is the progress of a drain, which the plugin reports.
type DrainRequestStatus struct {
	// Conditions report the progress of the drain. The plugin sets
	// DrainComplete to True after the pods leave the node.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequestList

// +kubebuilder:object:root=true

// DrainRequestList is a list of DrainRequests.
type DrainRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []DrainRequest `json:"items"`
}
