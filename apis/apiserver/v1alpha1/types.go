package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// IncidentStatus is the status of an incident, as the agent reports it: the
// IncidentStatus enum of the incident gRPC API.
// +enum
type IncidentStatus string

const (
	// IncidentStatusCritical is a failure.
	IncidentStatusCritical IncidentStatus = "CRITICAL"
	// IncidentStatusWarning is a degradation.
	IncidentStatusWarning IncidentStatus = "WARNING"
	// IncidentStatusResolved is the end of a failure or of a degradation.
	IncidentStatusResolved IncidentStatus = "RESOLVED"
)

// ScopeType is the scope of an impact or of a recovery step: the ScopeType
// enum of the incident gRPC API.
// +enum
type ScopeType string

const (
	// ScopeDevice is a single device of a node.
	ScopeDevice ScopeType = "DEVICE"
	// ScopeNode is a whole node.
	ScopeNode ScopeType = "NODE"
	// ScopeNodeGroup is a group of nodes that act together, such as a rack.
	ScopeNodeGroup ScopeType = "NODE_GROUP"
	// ScopeNone is no entity.
	ScopeNone ScopeType = "NONE"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// IncidentReport is one report of an incident, as an agent sent it to the
// incident gRPC API. The apiserver keeps the history of the incidents as
// IncidentReports. A report does not change after the apiserver stores it. An
// Incident has only the open failures of a node.
//
// The apiserver sets the name of a report. The name is the first 7 hexadecimal
// characters of the SHA-256 of the spec with no startTime, as a short hash of
// git. The annotation apiserver.accelerator-health.node.x-k8s.io/hash holds the
// full hash. The hash reads the spec in a canonical form, so the order of the
// keys and the whitespace in the measurements do not change it.
//
// Thus a heartbeat that sends the same incident again gets the same name,
// also with another startTime. The apiserver then writes nothing, and the reply
// is AlreadyExists. A new status, reason or measurement gives a new report.
// Two different specs can get the same name. The apiserver then keeps the first
// report, and refuses the second report with a Conflict.
//
// This version serves create, get and list, with no watch.
type IncidentReport struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the incident, as the agent reported it.
	// +required
	Spec IncidentReportSpec `json:"spec,omitempty"`

	// Status is empty.
	// +optional
	Status IncidentReportStatus `json:"status,omitempty"`
}

// IncidentReportSpec is the incident, as the agent sent it: the Incident
// message of the incident gRPC API. The apiserver keeps the fields as they are.
// The lengths are in bytes.
type IncidentReportSpec struct {
	// Impact is the entity that the incident impacts.
	// +required
	Impact Impact `json:"impact,omitempty"`

	// Agent is the agent that reported the incident, such as a health check.
	// It has at most 253 bytes.
	// +required
	Agent string `json:"agent,omitempty"`

	// Reason is the reason of the incident, in PascalCase, such as
	// GpuDoubleBitEccError. It has at most 1024 bytes.
	// +optional
	Reason string `json:"reason,omitempty"`

	// Status is the status of the incident: CRITICAL for a failure, WARNING
	// for a degradation, and RESOLVED for the end of a failure or of a
	// degradation.
	// +required
	Status IncidentStatus `json:"status,omitempty"`

	// RecoveryLadder is the recovery steps that the agent suggests, the
	// preferred step first. It has at most 16 steps.
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Measurements are the measurements of the agent, such as an error code
	// and its message. Each value is a google.protobuf.Any in its JSON form:
	// a JSON object with the @type of its message, and at most 1024 bytes.
	// There are at most 32 measurements, and each key has at most 64 bytes.
	// +optional
	Measurements map[string]runtime.RawExtension `json:"measurements,omitempty"`

	// StartTime is the start of the incident: start_timestamp_utc of the
	// gRPC API. The name of the report does not include it.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ValidationTests are the names of the tests that confirm the recovery.
	// There are at most 16 tests, and each name has at most 253 bytes.
	// +listType=atomic
	// +optional
	ValidationTests []string `json:"validationTests,omitempty"`
}

// Impact is the entity that an incident impacts: the Impact message of the
// incident gRPC API. At most one of id, name and label identifies the entity,
// as the identifier oneof of the gRPC API does.
type Impact struct {
	// Scope is the scope of the entity.
	// +required
	Scope ScopeType `json:"scope,omitempty"`

	// ComponentKind is the kind of the entity, such as GPU or node. It has at
	// most 64 bytes.
	// +optional
	ComponentKind string `json:"componentKind,omitempty"`

	// ID is the ID of the entity, such as the ID of a device. It has at most
	// 253 bytes.
	// +optional
	ID string `json:"id,omitempty"`

	// Name is the name of the entity, such as the name of a node. It has at
	// most 253 bytes.
	// +optional
	Name string `json:"name,omitempty"`

	// Label is a label of a group of entities, such as rack=rack-10. It has at
	// most 381 bytes.
	// +optional
	Label string `json:"label,omitempty"`

	// Node is the node of the entity. For a device, it is the node that has
	// the device. It is the name of a node: a DNS subdomain.
	// +optional
	Node string `json:"node,omitempty"`
}

// RecoveryStep is one step of a recovery ladder: the RecoveryStep message of
// the incident gRPC API.
type RecoveryStep struct {
	// Scope is the scope of the recovery. It can differ from the scope of the
	// impact.
	// +required
	Scope ScopeType `json:"scope,omitempty"`

	// SuggestedAction is the recovery action that the agent suggests, such as
	// REBOOT or COMPONENT_RESET. It has at most 64 bytes.
	// +required
	SuggestedAction string `json:"suggestedAction,omitempty"`
}

// IncidentReportStatus is empty. A report is a record: no controller acts on
// it. The apiserver removes a status from a new report.
type IncidentReportStatus struct{}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// IncidentReportList is a list of IncidentReports.
type IncidentReportList struct {
	metav1.TypeMeta `json:",inline"`
	// +optional
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the IncidentReports.
	Items []IncidentReport `json:"items"`
}
