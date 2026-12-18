package apiserver

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// IncidentStatus is the status of an incident, as the agent reports it.
type IncidentStatus string

// The statuses of an incident: the IncidentStatus enum of the incident gRPC
// API.
const (
	IncidentStatusCritical IncidentStatus = "CRITICAL"
	IncidentStatusWarning  IncidentStatus = "WARNING"
	IncidentStatusResolved IncidentStatus = "RESOLVED"
)

// ScopeType is the scope of an impact or of a recovery step.
type ScopeType string

// The scopes: the ScopeType enum of the incident gRPC API.
const (
	ScopeDevice    ScopeType = "DEVICE"
	ScopeNode      ScopeType = "NODE"
	ScopeNodeGroup ScopeType = "NODE_GROUP"
	ScopeNone      ScopeType = "NONE"
)

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// IncidentReport is one report of an incident, as an agent sent it. The
// versioned types tell more.
type IncidentReport struct {
	metav1.TypeMeta
	metav1.ObjectMeta

	Spec   IncidentReportSpec
	Status IncidentReportStatus
}

// IncidentReportSpec is the Incident message of the incident gRPC API.
type IncidentReportSpec struct {
	Impact          Impact
	Agent           string
	Reason          string
	Status          IncidentStatus
	RecoveryLadder  []RecoveryStep
	Measurements    map[string]runtime.RawExtension
	StartTime       *metav1.Time
	ValidationTests []string
}

// Impact is the impacted entity of an incident.
type Impact struct {
	Scope         ScopeType
	ComponentKind string
	ID            string
	Name          string
	Label         string
	Node          string
}

// RecoveryStep is one step of a recovery ladder.
type RecoveryStep struct {
	Scope           ScopeType
	SuggestedAction string
}

// IncidentReportStatus is empty: an IncidentReport is a record, with no
// progress.
type IncidentReportStatus struct{}

// +k8s:deepcopy-gen:interfaces=k8s.io/apimachinery/pkg/runtime.Object

// IncidentReportList is a list of IncidentReports.
type IncidentReportList struct {
	metav1.TypeMeta
	metav1.ListMeta

	Items []IncidentReport
}
