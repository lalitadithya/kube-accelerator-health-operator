package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// IncidentType is the type of an entry of an Incident: a failure or a degradation, and the scope of its remediation.
// +kubebuilder:validation:Enum=DeviceFailed;DeviceDegraded;NodeFailed;NodeDegraded;NodeGroupFailed;NodeGroupDegraded
type IncidentType string

// The types of the entries of an Incident.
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
// +kubebuilder:validation:Enum=DEVICE;NODE;NODE_GROUP
type ScopeType string

const (
	// ScopeDevice is a single device of a node.
	ScopeDevice ScopeType = "DEVICE"
	// ScopeNode is a whole node.
	ScopeNode ScopeType = "NODE"
	// ScopeNodeGroup is a group of nodes that act together, such as a rack.
	ScopeNodeGroup ScopeType = "NODE_GROUP"
)

// IncidentKind is the kind of the Incidents, in each API group that serves them.
const IncidentKind = "Incident"

// EntityKindNode is the kind of a node in an EntitySelector.
const EntityKindNode = "Node"

// MaxEntities is the most impacts of an Incident, and the most devices of a drain plan: one cap for both.
const MaxEntities = 8

// CopyAgent is the agent of the copies of the incident controller, as the pattern of Impact.Agent names it.
const CopyAgent = "incident-controller"

// TraceparentAnnotation is the annotation of a W3C trace context, as the value of the traceparent header.
const TraceparentAnnotation = "accelerator-health.node.x-k8s.io/traceparent"

// The label of a pod that collects the logs of a node for an Incident.
const (
	// LogCollectorLabel is the label of each log collector pod, with LogCollectorLabelValue.
	LogCollectorLabel = "accelerator-health.node.x-k8s.io/log-collector"
	// LogCollectorLabelValue is the value of LogCollectorLabel.
	LogCollectorLabelValue = "true"
)

// NodeState is the state of the pipeline of a node: the label state of the gauge accelerator_health_incident_state.
// NVSentinel: commons/pkg/statemanager/statemanager.go: NVSentinelStateLabelValue
type NodeState string

// The states of the pipeline of a node. A node with no Incident in the pipeline has no state.
const (
	// NodeStateQuarantined is the state of a quarantined node.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: QuarantinedLabelValue
	NodeStateQuarantined NodeState = "quarantined"
	// NodeStateDraining is the state while the drain moves the pods.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: DrainingLabelValue
	NodeStateDraining NodeState = "draining"
	// NodeStateDrainSucceeded is the state after the drain.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: DrainSucceededLabelValue
	NodeStateDrainSucceeded NodeState = "drain-succeeded"
	// NodeStateDrainFailed is the state after a drain that failed.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: DrainFailedLabelValue
	NodeStateDrainFailed NodeState = "drain-failed"
	// NodeStateLogCollecting is the state while the pod of the log collection runs, or after an error of the stage.
	NodeStateLogCollecting NodeState = "log-collecting"
	// NodeStateLogCollectionSucceeded is the state after the log collection.
	NodeStateLogCollectionSucceeded NodeState = "log-collection-succeeded"
	// NodeStateRemediating is the state while the remediation and its validation run.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: RemediatingLabelValue
	NodeStateRemediating NodeState = "remediating"
	// NodeStateRemediationSucceeded is the state after the remediation, and after its tests when the ladder has tests.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: RemediationSucceededLabelValue
	NodeStateRemediationSucceeded NodeState = "remediation-succeeded"
	// NodeStateRemediationFailed is the state after a remediation that failed.
	// NVSentinel: commons/pkg/statemanager/statemanager.go: RemediationFailedLabelValue
	NodeStateRemediationFailed NodeState = "remediation-failed"
)

// The condition types of an Incident: one for each stage of the pipeline.
const (
	// ConditionQuarantined is the state of the quarantine: the cordon, the taints and the labels on the Node.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained is the state of the drain of the workloads from the node.
	ConditionDrained = "Drained"
	// ConditionLogCollected is the state of the log collection of the drained node.
	ConditionLogCollected = "LogCollected"
	// ConditionRemediated is the state of the remediation and of the validation of the impacted entities.
	ConditionRemediated = "Remediated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed its work.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage whose work runs: a drain, a RemediationRequest or a ValidationRequest.
	ReasonInProgress = "InProgress"
	// ReasonStarted is the reason of Remediated with a new plan that the stage stored, before its first request.
	ReasonStarted = "Started"
	// ReasonUnquarantined is the reason of Quarantined after the removal of the quarantine.
	ReasonUnquarantined = "Unquarantined"
	// ReasonFailed is the reason of a stage that failed.
	ReasonFailed = "Failed"
)

// StageRequestType is the kind of a request of a stage.
// +kubebuilder:validation:Enum=Escalation
type StageRequestType string

// The kinds of the requests of a stage.
const (
	// StageRequestEscalation asks for a copy of the impact in the entry of the next scope with the same severity.
	StageRequestEscalation StageRequestType = "Escalation"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// Incident is the failures of one entity, a node or a node group, and the progress of the pipeline on them.
// +kubebuilder:printcolumn:name="Paused",type=boolean,JSONPath=`.spec.responsePaused`
// +kubebuilder:printcolumn:name="Quarantined",type=string,JSONPath=`.status.conditions[?(@.type=="Quarantined")].reason`
// +kubebuilder:printcolumn:name="Drained",type=string,JSONPath=`.status.conditions[?(@.type=="Drained")].reason`
// +kubebuilder:printcolumn:name="LogCollected",type=string,JSONPath=`.status.conditions[?(@.type=="LogCollected")].reason`
// +kubebuilder:printcolumn:name="Remediated",type=string,JSONPath=`.status.conditions[?(@.type=="Remediated")].reason`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
//
//nolint:lll // kubebuilder marker must stay on one line
type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the entries of the entity.
	// +optional
	Spec IncidentSpec `json:"spec,omitempty"`

	// Status is the progress of the pipeline.
	// +optional
	Status IncidentStatus `json:"status,omitempty"`
}

// IncidentSpec is the entries of the entity of an Incident.
type IncidentSpec struct {
	// ResponsePaused is true while the pipeline stops its response to the entries of the Incident.
	// +optional
	ResponsePaused bool `json:"responsePaused,omitempty"`

	// Incidents are the entries of the entity, one for each type.
	// +kubebuilder:validation:MaxItems=6
	// +listType=map
	// +listMapKey=type
	// +optional
	Incidents []IncidentEntry `json:"incidents,omitempty"`

	// NodeMeta is the name and the UID of the Node of the Incident.
	// +required
	NodeMeta *NodeMeta `json:"nodeMeta,omitempty"`
}

// NodeMeta is the name and the UID of a Node.
type NodeMeta struct {
	// Name is the name of the Node.
	// +kubebuilder:validation:MaxLength=253
	// +required
	Name string `json:"name"`

	// UID is the UID of the Node.
	// +required
	UID types.UID `json:"uid"`
}

// IncidentEntry is one entry of an Incident: the impacts of one type on the entity.
type IncidentEntry struct {
	// Type is the type of the entry.
	// +required
	Type IncidentType `json:"type"`

	// Selector selects the node or the node group of a node or a node-group entry, and is empty for a device entry.
	// +optional
	Selector *EntitySelector `json:"selector,omitempty"`

	// Impact are the impacts of the entry, one for each entity, reason and agent; the list only grows.
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=entity
	// +listMapKey=reason
	// +listMapKey=agent
	// +optional
	Impact []Impact `json:"impact,omitempty"`
}

// Impact is one entity, reason and agent of an entry, with the recovery that the agent suggests, resolved or not.
type Impact struct {
	// Entity is the impacted device as kind/match, such as gpu/GPU-0, in a device entry or a copy, or else empty.
	// +kubebuilder:validation:MaxLength=446
	// +kubebuilder:validation:Pattern=`^([a-z]+/.+)?$`
	// +required
	Entity string `json:"entity"`

	// Reason is the reason of the impact in PascalCase, such as GpuXidError.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Z][A-Za-z0-9]*$`
	// +required
	Reason string `json:"reason"`

	// Agent is the service account of the agent of the impact as namespace/name, or incident-controller in a copy.
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^([a-z0-9](-*[a-z0-9])*/[a-z0-9]([-.]*[a-z0-9])*|incident-controller)$`
	// +required
	Agent string `json:"agent"`

	// RecoveryLadder is the recovery steps that the agent suggests, the preferred step first; it cannot change once set.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Resolved is true when the impact is resolved, and false again when it is unresolved again; an apply always sets it.
	// +required
	Resolved bool `json:"resolved"`

	// Revision is 1 for the first unresolved impact, and grows by one each time it is unresolved again after it resolved.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Revision int32 `json:"revision,omitempty"`

	// ValidationTests are the names of the ValidationTests that the agent asks for; their pass resolves the impact.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=253
	// +listType=atomic
	// +optional
	ValidationTests []string `json:"validationTests,omitempty"`
}

// EntitySelector selects an entity: a device, a node or a node group.
type EntitySelector struct {
	// Kind is the kind of the entity: a device kind in lowercase letters such as gpu, Node, or NodeGroup.
	// +kubebuilder:validation:MaxLength=64
	// +required
	Kind string `json:"kind"`

	// Match identifies the entity: the ID of a device, the name of a node, or the label of a node group.
	// +kubebuilder:validation:MaxLength=381
	// +optional
	Match string `json:"match,omitempty"`
}

// RecoveryStep is one step of a recovery ladder.
type RecoveryStep struct {
	// Scope is the scope of the recovery, which can differ from the scope of the impact.
	// +optional
	Scope ScopeType `json:"scope,omitempty"`

	// Action is the recovery action that the agents suggest, such as RESET or REBOOT.
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Action string `json:"action,omitempty"`
}

// IncidentStatus is the progress of the pipeline on an Incident.
type IncidentStatus struct {
	// Conditions are the states of the stages of the pipeline: Quarantined, Drained, LogCollected and Remediated.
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

	// LogCollection is the log collection of the drained node.
	// +optional
	LogCollection *LogCollectionStatus `json:"logCollection,omitempty"`

	// Remediation is the remediation and the validation of the impacted entities.
	// +optional
	Remediation *RemediationStatus `json:"remediation,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: RemediationRecord
// NVSentinel: fault-remediation/pkg/annotation/annotation_interface.go: EquivalenceGroupState

// RemediationStatus is the remediation and the validation of the impacted entities of a drained Incident.
type RemediationStatus struct {
	// Plan is the remediation and the validation that the stage planned for the generation of the condition Remediated.
	// +optional
	Plan *RemediationPlan `json:"plan,omitempty"`

	// Rule is the PipelinePolicy rule of the plan, whose circuit breaker pauses the stage.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Rule string `json:"rule,omitempty"`

	// Requests are the requests of the stage for work outside the stage; the list only grows.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	Requests []StageRequest `json:"requests,omitempty"`
}

// StageRequest is a request of a stage for work outside the stage on one impact, which the key of the impact names.
type StageRequest struct {
	// Type is the kind of the request.
	// +required
	Type StageRequestType `json:"type"`

	// IncidentType is the type of the entry of the impact.
	// +required
	IncidentType IncidentType `json:"incidentType"`

	// Agent is the agent of the impact as namespace/name, or incident-controller in a copy.
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:Pattern=`^([a-z0-9](-*[a-z0-9])*/[a-z0-9]([-.]*[a-z0-9])*|incident-controller)$`
	// +required
	Agent string `json:"agent"`

	// Entity is the entity of the impact as kind/match, or empty.
	// +kubebuilder:validation:MaxLength=446
	// +kubebuilder:validation:Pattern=`^([a-z]+/.+)?$`
	// +required
	Entity string `json:"entity"`

	// Reason is the reason of the impact.
	// +kubebuilder:validation:MaxLength=32
	// +kubebuilder:validation:Pattern=`^[A-Z][A-Za-z0-9]*$`
	// +required
	Reason string `json:"reason"`

	// Revision is the revision of the impact at the request.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Revision int32 `json:"revision,omitempty"`
}

// RemediationPlan is the remediation and the validation that the rule of the entry gives each impacted entity.
type RemediationPlan struct {
	// Type is the type of the entry of the plan, which a stage compares in the precedence order of the types.
	// +optional
	Type IncidentType `json:"type,omitempty"`

	// Targets are the entities of the entry of the plan, resolved or not, each with its merged recovery ladder.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	Targets []RemediationTarget `json:"targets,omitempty"`

	// Parameters are the parameters of the remediation policy of the rule, for the RemediationRequests.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`

	// Tests are the ValidationTests of the revalidation policy of the rule, for the ValidationRequests.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`
}

// RemediationTarget is one entity of a remediation plan, with the recovery ladders of its impacts merged in one.
type RemediationTarget struct {
	// Entity selects the entity: the node or the node group of the entry, or a device of a device entry.
	// +required
	Entity EntitySelector `json:"entity"`

	// RecoveryLadder is the steps of the impacts of the entity, each step once, the narrowest scope first.
	// +kubebuilder:validation:MaxItems=128
	// +listType=atomic
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Tests are the validation tests of the impacts of the entity, each once, which run with the tests of the rule.
	// +kubebuilder:validation:MaxItems=128
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// Revision is the sum of the revisions of the impacts of the entity, so a repeated failure gets a higher revision.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Revision int32 `json:"revision,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: NodeDrainerStatus
// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: DrainRecord

// DrainStatus is the drain of the node of a quarantined Incident: its plan, its policy, its start and its requests.
type DrainStatus struct {
	// Plan is the drain plan of the generation of the condition Drained.
	// +optional
	Plan *DrainPlan `json:"plan,omitempty"`

	// Rule is the PipelinePolicy rule of the plan, whose circuit breaker pauses the stage.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Rule string `json:"rule,omitempty"`

	// StartedAt is the time of the first step of the drain of the plan, from which DeleteAfterTimeout counts.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// Requests are the requests of the stage for work outside the stage; the list only grows.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	Requests []StageRequest `json:"requests,omitempty"`
}

// DrainPlan is the drain that the stage planned from one entry and the drain policy of its rule.
type DrainPlan struct {
	// Type is the type of the entry of the plan, which a stage compares in the precedence order of the types.
	// +optional
	Type IncidentType `json:"type,omitempty"`

	// Devices are the devices of a partial drain, or empty for a drain of the whole node.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	Devices []EntitySelector `json:"devices,omitempty"`

	// PodPolicies are the pod policies of the drain policy of the rule, in order.
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	PodPolicies []PodPolicy `json:"podPolicies,omitempty"`

	// Revision is the sum of the revisions of the impacts of the entry, so a repeated failure gets a higher revision.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Revision int32 `json:"revision,omitempty"`
}

// LogCollectionStatus is the log collection of a drained Incident: its plan and its policy.
type LogCollectionStatus struct {
	// Plan is the log collection plan of the generation of the condition LogCollected, or empty with no rule on.
	// +optional
	Plan *LogCollectionPlan `json:"plan,omitempty"`

	// Rule is the PipelinePolicy rule of the plan, whose circuit breaker pauses the stage.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Rule string `json:"rule,omitempty"`
}

// LogCollectionPlan is the log collection that the stage planned from one entry and the log collection policy.
type LogCollectionPlan struct {
	// Type is the type of the entry of the plan.
	// +required
	Type IncidentType `json:"type"`

	// Revision is the sum of the revisions of the impacts of the entry, so a repeated failure gets a higher revision.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Revision int32 `json:"revision,omitempty"`
}

// QuarantineStatus is the quarantine of an Incident: its plan, its policy, its rule and its requests.
type QuarantineStatus struct {
	// Plan is the quarantine plan of the generation of the condition Quarantined.
	// +optional
	Plan *QuarantinePlan `json:"plan,omitempty"`

	// Rule is the PipelinePolicy rule of the plan, whose circuit breaker counts the quarantine and pauses the stage.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Rule string `json:"rule,omitempty"`

	// Requests are the requests of the stage for work outside the stage; the list only grows.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	Requests []StageRequest `json:"requests,omitempty"`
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

// QuarantinePlan is the quarantine that the stage planned from the entries and the quarantine policies of their rules.
type QuarantinePlan struct {
	// Operation is Quarantine for an entry with an unresolved impact, or Unquarantine for a resolved Incident.
	// +required
	Operation QuarantineOperation `json:"operation"`

	// Type is the type of the entry of the plan, which a stage compares in the precedence order of the types.
	// +optional
	Type IncidentType `json:"type,omitempty"`

	// Cordon cordons the node when its enabled is true, as the cordon of the quarantine policy.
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
