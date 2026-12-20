package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ReportStatus is the status of an incident, as the agent reports it: the IncidentStatus enum of the incident gRPC API.
// +enum
// +kubebuilder:validation:Enum=CRITICAL;WARNING;RESOLVED;INFO
type ReportStatus string

const (
	// ReportStatusCritical is a failure.
	ReportStatusCritical ReportStatus = "CRITICAL"
	// ReportStatusWarning is a degradation.
	ReportStatusWarning ReportStatus = "WARNING"
	// ReportStatusResolved is the end of a failure or of a degradation.
	ReportStatusResolved ReportStatus = "RESOLVED"
	// ReportStatusInfo is an information, which only the history keeps.
	ReportStatusInfo ReportStatus = "INFO"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=ir
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.impact.node`
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agent`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.spec.reason`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.spec.status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// IncidentReport is one report of an incident, as an agent sent it to the incident gRPC API.
type IncidentReport struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the incident, as the agent reported it.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	// +required
	Spec IncidentReportSpec `json:"spec,omitempty"`
}

// IncidentReportSpec is the incident, as the agent sent it: the Incident message of the incident gRPC API.
type IncidentReportSpec struct {
	// Impact is the entity that the incident impacts.
	// +required
	Impact ReportImpact `json:"impact,omitempty"`

	// Agent is the agent that reported the incident, such as a health check.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Agent string `json:"agent,omitempty"`

	// Reason is the reason of the incident, in PascalCase, such as GpuDoubleBitEccError.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Reason string `json:"reason,omitempty"`

	// Status is CRITICAL for a failure, WARNING for a degradation, RESOLVED for their end, or INFO for an information.
	// +required
	Status ReportStatus `json:"status,omitempty"`

	// DryRun is true for an incident that the agent sent as a dry run: dry_run of the incident gRPC API.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// RecoveryLadder is the recovery steps that the agent suggests, the preferred step first.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(s, has(s.scope) && has(s.action) && s.action.size() <= 64)"
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Measurements are the measurements of the agent, such as an error code, as google.protobuf.Any values in JSON.
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.size() >= 1 && k.size() <= 64)"
	// +optional
	Measurements map[string]runtime.RawExtension `json:"measurements,omitempty"`

	// StartTime is the start of the incident: start_timestamp_utc of the incident gRPC API.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ValidationTests are the names of the tests that confirm the recovery.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	ValidationTests []string `json:"validationTests,omitempty"`
}

// ReportImpact is the entity that an incident impacts: the Impact message of the incident gRPC API.
// +kubebuilder:validation:XValidation:rule="[has(self.id), has(self.name), has(self.label)].filter(x, x).size() <= 1"
type ReportImpact struct {
	// Scope is the scope of the entity.
	// +required
	Scope ScopeType `json:"scope,omitempty"`

	// ComponentKind is the kind of the entity, such as GPU or node.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	ComponentKind string `json:"componentKind,omitempty"`

	// ID is the ID of the entity, such as the ID of a device.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ID string `json:"id,omitempty"`

	// Name is the name of the entity, such as the name of a node.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// Label is a label of a group of entities, such as rack=rack-10.
	// +kubebuilder:validation:MaxLength=381
	// +optional
	Label string `json:"label,omitempty"`

	// Node is the name of the node of the entity: for a device, the node that has the device.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +optional
	Node string `json:"node,omitempty"`
}

// +kubebuilder:object:root=true

// IncidentReportList is a list of IncidentReports.
type IncidentReportList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the IncidentReports.
	Items []IncidentReport `json:"items"`
}
