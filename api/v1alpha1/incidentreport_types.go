package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ReportStatus is the status of an incident, as the agent reports it: the
// IncidentStatus enum of the incident gRPC API.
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
	// ReportStatusInfo is an information. The incident service does not
	// process it: only the history keeps it.
	ReportStatusInfo ReportStatus = "INFO"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=ir
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.impact.node`
// +kubebuilder:printcolumn:name="Agent",type=string,JSONPath=`.spec.agent`
// +kubebuilder:printcolumn:name="Reason",type=string,JSONPath=`.spec.reason`
// +kubebuilder:printcolumn:name="Status",type=string,JSONPath=`.spec.status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// IncidentReport is one report of an incident, as an agent sent it to the
// incident gRPC API: the history of the incidents. A report does not change
// after its create. An Incident has only the open failures of a node. With
// the history on, the incident service creates a report for each incident
// that it receives, also for an incident that it does not process. The report
// is a custom resource, or a resource of the apiserver when it keeps the
// Incidents in MongoDB.
//
// The name of a report is the first 12 hexadecimal characters of the SHA-256
// of its spec, as a short hash of git. The annotation
// api.accelerator-health.node.x-k8s.io/hash holds the full hash. The hash
// reads the spec in a canonical form, so the order of the keys and the
// whitespace in the measurements do not change it. The start time is part of
// the hash: a resend of an incident keeps its name, and a new occurrence with
// a new start time gets a new report. A create of a stored report returns
// AlreadyExists.
type IncidentReport struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the incident, as the agent reported it. It does not change.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
	// +required
	Spec IncidentReportSpec `json:"spec,omitempty"`
}

// IncidentReportSpec is the incident, as the agent sent it: the Incident
// message of the incident gRPC API. The lengths are in bytes.
type IncidentReportSpec struct {
	// Impact is the entity that the incident impacts.
	// +required
	Impact ReportImpact `json:"impact,omitempty"`

	// Agent is the agent that reported the incident, such as a health check.
	// It has at most 253 bytes.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Agent string `json:"agent,omitempty"`

	// Reason is the reason of the incident, in PascalCase, such as
	// GpuDoubleBitEccError. It has at most 1024 bytes.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	Reason string `json:"reason,omitempty"`

	// Status is the status of the incident: CRITICAL for a failure, WARNING
	// for a degradation, RESOLVED for the end of a failure or of a
	// degradation, and INFO for an information.
	// +required
	Status ReportStatus `json:"status,omitempty"`

	// DryRun is true for an incident that the agent sent as a dry run: the
	// incident service did not process it. It is dry_run of the gRPC API.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// RecoveryLadder is the recovery steps that the agent suggests, the
	// preferred step first. It has at most 16 steps. Each step has a scope,
	// and an action of at most 64 bytes.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:XValidation:rule="self.all(s, has(s.scope) && has(s.action) && s.action.size() <= 64)"
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Measurements are the measurements of the agent, such as an error code
	// and its message. Each value is a google.protobuf.Any in its JSON form:
	// a JSON object with the @type of its message, and at most 1024 bytes.
	// There are at most 32 measurements, and each key has 1 to 64 bytes.
	// +kubebuilder:validation:MaxProperties=32
	// +kubebuilder:validation:XValidation:rule="self.all(k, k.size() >= 1 && k.size() <= 64)"
	// +optional
	Measurements map[string]runtime.RawExtension `json:"measurements,omitempty"`

	// StartTime is the start of the incident: start_timestamp_utc of the
	// gRPC API.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ValidationTests are the names of the tests that confirm the recovery.
	// There are at most 16 tests, and each name has 1 to 253 bytes.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	ValidationTests []string `json:"validationTests,omitempty"`
}

// ReportImpact is the entity that an incident impacts: the Impact message of
// the incident gRPC API. At most one of id, name and label identifies the
// entity, as the identifier oneof of the gRPC API does.
// +kubebuilder:validation:XValidation:rule="[has(self.id), has(self.name), has(self.label)].filter(x, x).size() <= 1"
type ReportImpact struct {
	// Scope is the scope of the entity.
	// +required
	Scope ScopeType `json:"scope,omitempty"`

	// ComponentKind is the kind of the entity, such as GPU or node. It has at
	// most 64 bytes.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	ComponentKind string `json:"componentKind,omitempty"`

	// ID is the ID of the entity, such as the ID of a device. It has at most
	// 253 bytes.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	ID string `json:"id,omitempty"`

	// Name is the name of the entity, such as the name of a node. It has at
	// most 253 bytes.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// Label is a label of a group of entities, such as rack=rack-10. It has at
	// most 381 bytes.
	// +kubebuilder:validation:MaxLength=381
	// +optional
	Label string `json:"label,omitempty"`

	// Node is the node of the entity. For a device, it is the node that has
	// the device. It is the name of a node: a DNS subdomain.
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
