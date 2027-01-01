package v1alpha1

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NVSentinel: plugins/slinky-drainer/pkg/controller/drainrequest_controller.go: drainCompleteConditionType

// ConditionDrainComplete is the condition of a DrainRequest that the drain plugin sets to True after the pods leave.
const ConditionDrainComplete = "DrainComplete"

// DrainPlanAnnotation holds the hash of the drain plan of a DrainRequest: the type, the revision and the devices.
const DrainPlanAnnotation = "accelerator-health.node.x-k8s.io/drain-plan"

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequest

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.nodeName`
// +kubebuilder:printcolumn:name="Complete",type=string,JSONPath=`.status.conditions[?(@.type=="DrainComplete")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DrainRequest gives the drain of a node to a drain plugin.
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

// DrainRequestSpec is the drain that the core asks for, and the Incident that causes it.
type DrainRequestSpec struct {
	// IncidentRef is the Incident of the drain: the group that serves the Incidents, the kind Incident, and the name.
	// +required
	IncidentRef corev1.TypedObjectReference `json:"incidentRef"`

	// NodeName is the node to drain.
	// +kubebuilder:validation:Required
	NodeName string `json:"nodeName"`

	// Pods are the pods that the plugin drains, by namespace: the pods with the mode External.
	// +optional
	Pods map[string][]string `json:"pods,omitempty"`
}

// NVSentinel: plugins/slinky-drainer/api/v1alpha1/types.go: DrainRequestStatus

// DrainRequestStatus is the progress of a drain, which the plugin reports.
type DrainRequestStatus struct {
	// Conditions report the progress of the drain, such as DrainComplete.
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

	// Items are the DrainRequests.
	Items []DrainRequest `json:"items"`
}
