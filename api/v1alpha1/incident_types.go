package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// IncidentType is the kind of a failure of an Incident: a failure or a degradation, and the scope of its remediation.
// +kubebuilder:validation:Enum=DeviceFailed;DeviceDegraded;NodeFailed;NodeDegraded;NodeGroupFailed;NodeGroupDegraded
type IncidentType string

// The kinds of the failures of an Incident.
const (
	// IncidentTypeDeviceFailed is a failure of a device.
	IncidentTypeDeviceFailed IncidentType = "DeviceFailed"
	// IncidentTypeDeviceDegraded is a degradation of a device.
	IncidentTypeDeviceDegraded IncidentType = "DeviceDegraded"
	// IncidentTypeNodeFailed is a failure of a node.
	IncidentTypeNodeFailed IncidentType = "NodeFailed"
	// IncidentTypeNodeDegraded is a degradation of a node.
	IncidentTypeNodeDegraded IncidentType = "NodeDegraded"
	// IncidentTypeNodeGroupFailed is a failure of a node group.
	IncidentTypeNodeGroupFailed IncidentType = "NodeGroupFailed"
	// IncidentTypeNodeGroupDegraded is a degradation of a node group.
	IncidentTypeNodeGroupDegraded IncidentType = "NodeGroupDegraded"
)

// ScopeType is the entity that a recovery step or an impact acts on: the ScopeType enum of the incident gRPC API.
// +enum
// +kubebuilder:validation:Enum=DEVICE;NODE;NODE_GROUP;NONE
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

// EntityKindNode is the kind of a node in an EntitySelector.
const EntityKindNode = "Node"

// NodeConditionsFinalizer is the finalizer of the node condition controller on an Incident.
const NodeConditionsFinalizer = "accelerator-health.node.x-k8s.io/node-conditions"

// TraceparentAnnotation is the annotation of a W3C trace context, as the value of the traceparent header.
const TraceparentAnnotation = "accelerator-health.node.x-k8s.io/traceparent"

// The condition types of an Incident: one for each stage of the pipeline.
const (
	// ConditionQuarantined is the state of the quarantine: the cordon, the taints and the labels on the Node.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained is the state of the drain of the workloads from the node.
	ConditionDrained = "Drained"
	// ConditionRemediated is the state of the remediation and of the validation of the impacted entities.
	ConditionRemediated = "Remediated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed its work.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage whose work runs: a drain, a RemediationRequest or a ValidationRequest.
	ReasonInProgress = "InProgress"
	// ReasonUnquarantined is the reason of Quarantined after the removal of the quarantine.
	ReasonUnquarantined = "Unquarantined"
	// ReasonFailed is the reason of a stage that failed.
	ReasonFailed = "Failed"
	// ReasonSkipped is the reason of a stage that is on, when the failures were resolved before its work started.
	ReasonSkipped = "Skipped"
	// ReasonStopped is the reason of a stage whose plan of the generation is empty, after the plan of an older one.
	ReasonStopped = "Stopped"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// Incident is the failures of one entity, a node or a node group, and the progress of the pipeline on them.
type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the failures of the entity.
	// +optional
	Spec IncidentSpec `json:"spec,omitempty"`

	// Status is the progress of the pipeline.
	// +optional
	Status IncidentStatus `json:"status,omitempty"`
}

// IncidentSpec is the failures of the entity of an Incident.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.nodeUID) || has(self.nodeUID) && self.nodeUID == oldSelf.nodeUID",message="nodeUID is immutable"
//
//nolint:lll // kubebuilder marker must stay on one line
type IncidentSpec struct {
	// Incidents are the failures of the entity, one for each type.
	// +optional
	Incidents []IncidentEntry `json:"incidents,omitempty"`

	// NodeUID is the UID of the Node when the incident service created the Incident.
	// +optional
	NodeUID types.UID `json:"nodeUID,omitempty"`
}

// IncidentEntry is one failure of the entity of an Incident.
type IncidentEntry struct {
	// Type is the kind of the failure.
	// +required
	Type IncidentType `json:"type"`

	// Status is True while the failure is open, False after it is resolved, and Unknown when its state is not known.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`

	// LastTransitionTime is the last time that the status changed.
	// +optional
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`

	// Message is a human-readable description of the failure.
	// +optional
	Message string `json:"message,omitempty"`

	// Impact is the entities that the failure impacts.
	// +optional
	Impact []Impact `json:"impact,omitempty"`
}

// Impact is one entity that a failure impacts, and the recovery that the reporters suggest for it.
type Impact struct {
	// Selector selects the impacted entity.
	// +required
	Selector EntitySelector `json:"selector"`

	// RecoveryLadder is the recovery steps that the reporters suggest, the preferred step first.
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Reasons are the reasons of the failure that the reporters gave, in PascalCase, such as ThermalLimitReached.
	// +optional
	Reasons []string `json:"reasons,omitempty"`
}

// EntitySelector selects an entity: a device, a node or a node group.
type EntitySelector struct {
	// Kind is the kind of the entity: a device kind such as GPU, Node, or NodeGroup.
	// +required
	Kind string `json:"kind"`

	// Match identifies the entity: the ID of a device, the name of a node, or the label of a node group.
	// +optional
	Match string `json:"match,omitempty"`
}

// RecoveryStep is one step of a recovery ladder.
type RecoveryStep struct {
	// Scope is the scope of the recovery, which can differ from the scope of the impact.
	// +optional
	Scope ScopeType `json:"scope,omitempty"`

	// Action is the recovery action that the reporters suggest, such as RESET or REBOOT.
	// +optional
	Action string `json:"action,omitempty"`
}

// IncidentStatus is the progress of the pipeline on an Incident.
type IncidentStatus struct {
	// Conditions are the states of the stages of the pipeline: Quarantined, Drained and Remediated.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Quarantine is the quarantine of the node.
	// +optional
	Quarantine *QuarantineStatus `json:"quarantine,omitempty"`

	// Drain is the drain of the node.
	// +optional
	Drain *DrainStatus `json:"drain,omitempty"`

	// Remediation is the remediation and the validation of the impacted entities.
	// +optional
	Remediation *RemediationStatus `json:"remediation,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: RemediationRecord
// NVSentinel: fault-remediation/pkg/annotation/annotation_interface.go: EquivalenceGroupState

// RemediationStatus is the remediation and the validation of the impacted entities of a drained Incident.
type RemediationStatus struct {
	// Plan is the remediation and the validation that the stage planned for the generation.
	// +optional
	Plan *RemediationPlan `json:"plan,omitempty"`

	// ObservedGeneration is the generation of the Incident of the plan and of the condition Remediated.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// RemediationPlan is the remediation and the validation that the rule of the failure gives each impacted entity.
type RemediationPlan struct {
	// Entities are the impacted entities of the failure of the plan, as the spec names them.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Entities []PlannedEntity `json:"entities,omitempty"`

	// Parameters are the parameters of the remediation section of the rule, for the RemediationRequests.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`

	// Tests are the ValidationTests of the revalidation section of the rule, for the ValidationRequests.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`
}

// PlannedEntity is an impacted entity of a remediation plan: the failure and the impact that name it in the spec.
type PlannedEntity struct {
	// Type is the type of the failure whose impact names the entity.
	// +required
	Type IncidentType `json:"type"`

	// Index is the place of the impact in the impact list of the failure, from 0. The list only grows.
	// +kubebuilder:validation:Minimum=0
	// +required
	Index int32 `json:"index"`

	// Selector selects the impacted entity, as the impact does.
	// +required
	Selector EntitySelector `json:"selector"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: NodeDrainerStatus
// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: DrainRecord

// DrainStatus is the drain of the node of a quarantined Incident: its plan, and the generation of its apply.
type DrainStatus struct {
	// Plan is the drain plan of the generation, or empty when no failure is True after an older plan.
	// +optional
	Plan *DrainPlan `json:"plan,omitempty"`

	// ObservedGeneration is the generation of the Incident of the plan and of the condition Drained.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// DrainPlan is the drain that the stage planned from one failure and the drain section of its rule.
type DrainPlan struct {
	// Devices are the devices of a partial drain, or empty for a drain of the whole node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Devices []EntitySelector `json:"devices,omitempty"`

	// Policies are the pod policies of the drain section of the rule, in order.
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	Policies []PodPolicy `json:"policies,omitempty"`
}

// QuarantineStatus is the quarantine of an Incident: its plan, and the generation of its apply.
type QuarantineStatus struct {
	// Plan is the quarantine plan of the generation.
	// +optional
	Plan *QuarantinePlan `json:"plan,omitempty"`

	// ObservedGeneration is the generation of the Incident of the plan and of the condition Quarantined.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// QuarantineOperation is the operation of a quarantine plan.
// +kubebuilder:validation:Enum=Quarantine;Unquarantine
type QuarantineOperation string

// The operations of a quarantine plan.
const (
	// QuarantineOperationQuarantine applies the quarantine of the plan to the node.
	QuarantineOperationQuarantine QuarantineOperation = "Quarantine"
	// QuarantineOperationUnquarantine lifts the cordon, the taint and the label of the plan from the node.
	QuarantineOperationUnquarantine QuarantineOperation = "Unquarantine"
)

// QuarantinePlan is the quarantine that the stage planned from the failures and the quarantine sections of their rules.
type QuarantinePlan struct {
	// Operation is Quarantine for an open failure, or Unquarantine for the release of a resolved Incident.
	// +required
	Operation QuarantineOperation `json:"operation"`

	// Cordon cordons the node: an empty object, `cordon: {}`.
	// +optional
	Cordon *Cordon `json:"cordon,omitempty"`

	// Taints are the taints of the quarantine.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Taints []QuarantineTaint `json:"taints,omitempty"`

	// Labels are the labels of the quarantine.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Labels []QuarantineLabel `json:"labels,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: Taint

// QuarantineTaint is the taint of a quarantine plan: the key, the value and the effect of the taint of the rule.
type QuarantineTaint struct {
	// Key is the key of the taint.
	// +required
	Key string `json:"key"`

	// Value is the value of the taint.
	// +optional
	Value string `json:"value,omitempty"`

	// Effect is the effect of the taint.
	// +required
	Effect corev1.TaintEffect `json:"effect"`
}

// +kubebuilder:object:root=true

// IncidentList is a list of Incidents.
type IncidentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the Incidents.
	Items []Incident `json:"items"`
}
