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
	// ReportStatusCritical is a failure: its impacts go into the Failed entries.
	ReportStatusCritical ReportStatus = "CRITICAL"
	// ReportStatusWarning is a degradation: its impacts go into the Degraded entries.
	ReportStatusWarning ReportStatus = "WARNING"
	// ReportStatusResolved resolves the impacts of a CRITICAL or WARNING report of the reason.
	ReportStatusResolved ReportStatus = "RESOLVED"
	// ReportStatusInfo is an information, which only the history keeps.
	ReportStatusInfo ReportStatus = "INFO"
)

// IncidentReportKind is the kind of the IncidentReports, in each API group that serves them.
const IncidentReportKind = "IncidentReport"

// OverrideRuleAnnotation is the annotation of an IncidentReport whose incident an override rule changed: the rule name.
const OverrideRuleAnnotation = "accelerator-health.node.x-k8s.io/override-rule"

// The annotations of an audit event of a call of the incident gRPC API, which the authorization logs.
const (
	// AuditAgentAnnotation is the agent of the call: namespace/name of the service account of the caller.
	AuditAgentAnnotation = "accelerator-health.node.x-k8s.io/agent"
	// AuditSubresourceAnnotation is the subresource of incidents that allows the call.
	AuditSubresourceAnnotation = "accelerator-health.node.x-k8s.io/subresource"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster,shortName=ir
// +kubebuilder:printcolumn:name="Node",type=string,JSONPath=`.spec.node`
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
	// +required
	Spec IncidentReportSpec `json:"spec,omitempty"`
}

// IncidentReportSpec is one incident of a call, as the agent sent it: the Incident message of the incident gRPC API.
type IncidentReportSpec struct {
	// Node is the node of the call.
	// +kubebuilder:validation:MaxLength=253
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`
	// +required
	Node string `json:"node,omitempty"`

	// Agent is the agent that sent the call as namespace/name: the service account of its token.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?/[a-z0-9]([-.a-z0-9]*[a-z0-9])?$`
	// +required
	Agent string `json:"agent,omitempty"`

	// Reason is the reason of the incident, in PascalCase, such as GpuDoubleBitEccError.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Z][A-Za-z0-9]*$`
	// +required
	Reason string `json:"reason,omitempty"`

	// Status is CRITICAL for a failure, WARNING for a degradation, RESOLVED to resolve them, or INFO for an information.
	// +required
	Status ReportStatus `json:"status,omitempty"`

	// Impacts are the entities that the incident impacts.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Impacts []ReportImpact `json:"impacts,omitempty"`

	// DryRun is true for an incident that the agent sent as a dry run: dry_run of the incident gRPC API.
	// +optional
	DryRun bool `json:"dryRun,omitempty"`

	// RecoveryLadder is the recovery steps that the agent suggests, the preferred step first.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Measurements are the measurements of the agent, such as an error code, as google.protobuf.Any values in JSON.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Measurements map[string]runtime.RawExtension `json:"measurements,omitempty"`

	// ValidationTests are the names of the tests whose pass resolves the impacts.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	ValidationTests []string `json:"validationTests,omitempty"`
}

// ReportImpact is one entity that an incident impacts: the Impact message of the incident gRPC API.
type ReportImpact struct {
	// Scope is the scope of the entity.
	// +required
	Scope ScopeType `json:"scope,omitempty"`

	// ComponentKind is the kind of the entity in lowercase letters, such as gpu, or node for the node.
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-z]+$`
	// +required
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
