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

// QuarantineFinalizer is the finalizer of the quarantine stage on an Incident.
const QuarantineFinalizer = "accelerator-health.node.x-k8s.io/quarantine"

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
	// ConditionRemediated is the state of the remediation of the node.
	ConditionRemediated = "Remediated"
	// ConditionRevalidated is the state of the validation of the node after its failures are resolved.
	ConditionRevalidated = "Revalidated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed its work.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage whose work runs: a drain, a RemediationRequest or a ValidationRequest.
	ReasonInProgress = "InProgress"
	// ReasonPaused is the reason of Quarantined while the quarantine holds a resolved node until its validation ends.
	ReasonPaused = "Paused"
	// ReasonUnquarantined is the reason of Quarantined after the removal of the quarantine.
	ReasonUnquarantined = "Unquarantined"
	// ReasonReleased is the reason of Remediated after the core releases the node to the remediation plugin.
	ReasonReleased = "Released"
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
	// Conditions are the states of the stages of the pipeline: Quarantined, Drained, Remediated and Revalidated.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Quarantine is what the quarantine stage applied to the node.
	// +optional
	Quarantine *QuarantineStatus `json:"quarantine,omitempty"`

	// Drain is the drain of the node.
	// +optional
	Drain *DrainStatus `json:"drain,omitempty"`

	// Remediation is the remediation of the node.
	// +optional
	Remediation *RemediationStatus `json:"remediation,omitempty"`

	// Revalidation is the validation of the node after its failures are resolved.
	// +optional
	Revalidation *RevalidationStatus `json:"revalidation,omitempty"`
}

// RevalidationStatus is the validation of the node of an Incident after its failures are resolved.
type RevalidationStatus struct {
	// Request is the name of the ValidationRequest, or empty when the rule names no test.
	// +optional
	Request string `json:"request,omitempty"`

	// RuleSet is the rule whose revalidation section decided the tests, such as gpu-nodes/default.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// Tests are the ValidationTests of the revalidation section of the rule.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// StartTime is the time when the stage decided the validation.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ObservedGeneration is the generation of the Incident when the stage decided the validation.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: RemediationRecord
// NVSentinel: fault-remediation/pkg/annotation/annotation_interface.go: EquivalenceGroupState

// RemediationStatus is the remediation of the node of a drained Incident.
type RemediationStatus struct {
	// RuleSet is the rule whose remediation section decided the remediation, such as gpu-nodes/default.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// Action is the recovery action: the first step of the recovery ladder of the failure that the rule matched.
	// +optional
	Action string `json:"action,omitempty"`

	// Target is the entity of the action: the node, or a device of the node.
	// +optional
	Target *EntitySelector `json:"target,omitempty"`

	// Request is the name of the RemediationRequest.
	// +optional
	Request string `json:"request,omitempty"`

	// StartTime is the time when the stage decided the remediation.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ObservedGeneration is the generation of the Incident when the stage decided the remediation.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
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

// QuarantineStatus is what the quarantine stage applied to the node of an Incident.
type QuarantineStatus struct {
	// Cordoned is true when the quarantine keeps the node cordoned.
	// +optional
	Cordoned bool `json:"cordoned,omitempty"`

	// CordonPreExisting is true when the node had a cordon before the quarantine.
	// +optional
	CordonPreExisting bool `json:"cordonPreExisting,omitempty"`

	// Taints are the taints of the quarantine.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Taints []AppliedTaint `json:"taints,omitempty"`

	// Labels are the labels of the quarantine.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Labels []AppliedLabel `json:"labels,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: Taint

// AppliedTaint is a taint of a quarantine.
type AppliedTaint struct {
	// Key is the key of the taint.
	// +required
	Key string `json:"key"`

	// Value is the value of the taint.
	// +optional
	Value string `json:"value,omitempty"`

	// Effect is the effect of the taint.
	// +required
	Effect corev1.TaintEffect `json:"effect"`

	// PreExisting is true when the node had the taint before the quarantine.
	// +optional
	PreExisting bool `json:"preExisting,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: AppliedLabel

// AppliedLabel is a label of a quarantine, with the priority and the order of the rule that set its value.
type AppliedLabel struct {
	// Key is the key of the label.
	// +required
	Key string `json:"key"`

	// Value is the value of the label.
	// +optional
	Value string `json:"value,omitempty"`

	// Priority is the priority of the rule that set the value.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Order is the place of the rule that set the value, among the rules of all the policies.
	// +optional
	Order int32 `json:"order,omitempty"`
}

// +kubebuilder:object:root=true

// IncidentList is a list of Incidents.
type IncidentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the Incidents.
	Items []Incident `json:"items"`
}
