package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// IncidentType is the kind of failure of an incident entry. It follows the
// scope of the remediation.
// +kubebuilder:validation:Enum=DeviceFailed;DeviceDegraded;NodeFailed;NodeDegraded;NodeGroupFailed;NodeGroupDegraded
type IncidentType string

const (
	IncidentTypeDeviceFailed      IncidentType = "DeviceFailed"
	IncidentTypeDeviceDegraded    IncidentType = "DeviceDegraded"
	IncidentTypeNodeFailed        IncidentType = "NodeFailed"
	IncidentTypeNodeDegraded      IncidentType = "NodeDegraded"
	IncidentTypeNodeGroupFailed   IncidentType = "NodeGroupFailed"
	IncidentTypeNodeGroupDegraded IncidentType = "NodeGroupDegraded"
)

// ScopeType is the scope of a recovery step: the entity that it acts on.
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

// The condition types of an Incident, one for each stage of the pipeline.
const (
	// ConditionQuarantined reports the quarantine: a DRA device taint, or a
	// cordon or a taint of the Node.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained reports the drain of the workloads.
	ConditionDrained = "Drained"
	// ConditionRemediated reports the remediation.
	ConditionRemediated = "Remediated"
	// ConditionRevalidated reports the validation after the remediation.
	ConditionRevalidated = "Revalidated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed: the quarantine
	// was applied, or the drain, the remediation or the validation completed.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage in progress: the node is being
	// drained, the remediation is in progress, or a ValidationRequest was
	// created and the validation started.
	ReasonInProgress = "InProgress"
	// ReasonCancelled is the reason of every stage after an operator removed
	// the quarantine by hand.
	ReasonCancelled = "Cancelled"
	// ReasonPaused is the reason of a stage that waits: the incident is
	// resolved, but the quarantine stays until the node completes validation
	// (Quarantined), or the validation waits until the node meets the
	// readiness criteria (Revalidated).
	ReasonPaused = "Paused"
	// ReasonUnquarantined is the reason of Quarantined after the quarantine
	// that was applied is removed.
	ReasonUnquarantined = "Unquarantined"
	// ReasonReleased is the reason of Remediated after the node is released to
	// the remediation controller.
	ReasonReleased = "Released"
	// ReasonFailed is the reason of a stage that failed: the remediation
	// controller reported a failure, or the validation failed.
	ReasonFailed = "Failed"
	// ReasonStopped is the reason of Drained when a rule of the DrainPolicies
	// stops the drain, or no rule matches the node, and of Remediated when a
	// rule of the RemediationPolicies stops the remediation, or no rule
	// matches the failures of the node: the node stays quarantined, and is
	// not remediated.
	ReasonStopped = "Stopped"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// Incident is the open failures of an entity: a node or a node group. The
// router builds it from the reports of the health checks, the analyzers and
// the validators, and writes its spec. The stages of the pipeline report how
// far they are in its status.
//
// There is at most one Incident for each node or node group, and its failures
// are aggregated at the scope of their remediation: when a node needs a
// recovery, the device failures are dropped, and when all the nodes of a node
// group failed, the Incident is of the node group.
//
// An Incident is deleted when all its entities are unquarantined after it is
// resolved, 7 days after all its entities were unquarantined by hand, or after
// 14 days with no activity. Node conditions keep the health of the nodes for
// dashboards and alerts.
type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the open failures. Only the router writes it.
	// +optional
	Spec IncidentSpec `json:"spec,omitempty"`

	// Status is how far the pipeline is.
	// +optional
	Status IncidentStatus `json:"status,omitempty"`
}

// IncidentSpec is the open failures of the entity of an Incident.
type IncidentSpec struct {
	// Incidents are the failures of the entity. Their type follows the scope
	// of the remediation, so an Incident holds the entries of one scope:
	// device, node or node group.
	// +optional
	Incidents []IncidentEntry `json:"incidents,omitempty"`
}

// IncidentEntry is one failure of the entity of an Incident.
type IncidentEntry struct {
	// Type is the kind of failure.
	// +required
	Type IncidentType `json:"type"`

	// Status is True while the failure is open, False when it is resolved, and
	// Unknown when it cannot be told.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`

	// Message is a human-readable description of the failure.
	// +optional
	Message string `json:"message,omitempty"`

	// Impact is the impacted entities. The number of entities that can fail
	// on a node is capped.
	// +optional
	Impact []Impact `json:"impact,omitempty"`
}

// Impact is one impacted entity of a failure, and the recovery that the
// reporters suggest for it.
type Impact struct {
	// Selector selects the impacted entity.
	// +required
	Selector EntitySelector `json:"selector"`

	// RecoveryLadder is the suggested recovery steps, in order of preference.
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Reasons are the reasons of the failure that the reporters gave, in
	// PascalCase, for example ThermalLimitReached.
	// +optional
	Reasons []string `json:"reasons,omitempty"`
}

// EntitySelector selects an entity: a device, a node or a node group.
type EntitySelector struct {
	// Kind is the kind of the entity: a device kind such as GPU, Node, or
	// NodeGroup.
	// +required
	Kind string `json:"kind"`

	// Match identifies the entity of its kind: the PCI address of a device,
	// the name of a node, or the label of a node group, such as rack=rack-10.
	// +optional
	Match string `json:"match,omitempty"`
}

// RecoveryStep is one step of a recovery ladder.
type RecoveryStep struct {
	// Scope is the scope of the recovery. It can differ from the scope of the
	// impact.
	// +optional
	Scope ScopeType `json:"scope,omitempty"`

	// Action is the suggested recovery action, for example RESET or REBOOT.
	// +optional
	Action string `json:"action,omitempty"`
}

// IncidentStatus is how far the pipeline is with an Incident. Each stage of
// the pipeline sets its own condition.
type IncidentStatus struct {
	// Conditions are the stages of the pipeline: Quarantined, Drained,
	// Remediated and Revalidated.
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

	// Revalidation is the validation of the node after its remediation.
	// +optional
	Revalidation *RevalidationStatus `json:"revalidation,omitempty"`
}

// RevalidationState is the state of the validation of a node after its
// remediation.
// +kubebuilder:validation:Enum=Running;Succeeded;Failed
type RevalidationState string

const (
	// RevalidationStateRunning is a revalidation whose ValidationRequest
	// exists, and has not ended.
	RevalidationStateRunning RevalidationState = "Running"
	// RevalidationStateSucceeded is a revalidation whose ValidationRequest
	// succeeded: the node passed the tests. A revalidation with no test
	// succeeds at once, with no ValidationRequest.
	RevalidationStateSucceeded RevalidationState = "Succeeded"
	// RevalidationStateFailed is a revalidation whose ValidationRequest
	// failed, or is gone.
	RevalidationStateFailed RevalidationState = "Failed"
)

// RevalidationStatus is the validation of the node of an Incident after its
// remediation succeeded: one ValidationRequest with the tests of the rule of
// the RemediationPolicies that decided the remediation. A rule with no test
// needs no request: the revalidation succeeds at once. The remediation stage
// records it with the condition Revalidated, which ends the pipeline of the
// node. It replaces the validation
// annotation of the Node of the fault-quarantine of NVSentinel, which creates
// the ValidationRequest of the node when its quarantine ends.
type RevalidationStatus struct {
	// State is Running, Succeeded or Failed.
	// +required
	State RevalidationState `json:"state"`

	// Request is the name of the ValidationRequest of the revalidation. It is
	// empty when the revalidation has no test.
	// +optional
	Request string `json:"request,omitempty"`

	// Tests are the ValidationTests of the request.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// StartTime is when the ValidationRequest was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// RemediationState is the state of the remediation of a node.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed;Stopped
type RemediationState string

const (
	// RemediationStatePending is a remediation that the stage decided, and
	// whose RemediationRequest it creates next.
	RemediationStatePending RemediationState = "Pending"
	// RemediationStateRunning is a remediation whose RemediationRequest
	// exists, and has not ended.
	RemediationStateRunning RemediationState = "Running"
	// RemediationStateSucceeded is a remediation whose RemediationRequest
	// succeeded.
	RemediationStateSucceeded RemediationState = "Succeeded"
	// RemediationStateFailed is a remediation whose RemediationRequest
	// failed, was refused or is gone, or that could not start.
	RemediationStateFailed RemediationState = "Failed"
	// RemediationStateStopped is a remediation that a rule stopped, or that
	// no rule matched: the node stays quarantined.
	RemediationStateStopped RemediationState = "Stopped"
)

// RemediationStatus is the remediation of the node of a drained Incident. The
// remediation stage decides it once, after the drain, and records the
// decision before it creates the RemediationRequest, so that a change of the
// labels of the node does not change it, and a restart finds the request by
// its name. It holds what the fault-remediation section of the status of a
// NodeHealth object, and the remediation state annotation of the Node, hold
// in NVSentinel.
type RemediationStatus struct {
	// RuleSet is the rule of the RemediationPolicies that decided the
	// remediation: the name of the policy and of the rule, such as
	// gpu-nodes/default. It is empty when no rule matched.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// State is Pending, Running, Succeeded, Failed or Stopped.
	// +required
	State RemediationState `json:"state"`

	// Action is the recovery action: the first step of the recovery ladder
	// of the failure that the rule matched.
	// +optional
	Action string `json:"action,omitempty"`

	// Target is the entity that the action acts on: the node, or a device of
	// the node for a recovery at the scope of a device. The core does not
	// revalidate the node after the remediation of a device.
	// +optional
	Target *EntitySelector `json:"target,omitempty"`

	// Request is the name of the RemediationRequest of the remediation.
	// +optional
	Request string `json:"request,omitempty"`

	// StartTime is when the RemediationRequest was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// DrainState is the state of the drain of a node.
// +kubebuilder:validation:Enum=Running;Succeeded;Stopped
type DrainState string

const (
	// DrainStateRunning is a drain that moves the pods off the node.
	DrainStateRunning DrainState = "Running"
	// DrainStateSucceeded is a drain whose pods left the node.
	DrainStateSucceeded DrainState = "Succeeded"
	// DrainStateStopped is a drain that a rule stopped, or that no rule
	// matched: the node stays quarantined, and is not remediated.
	DrainStateStopped DrainState = "Stopped"
)

// DrainStatus is the drain of the node of a quarantined Incident. The drain
// stage decides it once, when the drain starts, and records the decision
// before it moves any pod, so that a change of the labels of the node during
// the drain does not change it. It holds what the node-drainer section of the
// status of a NodeHealth object holds in NVSentinel.
type DrainStatus struct {
	// RuleSet is the rule of the DrainPolicies that decided the drain: the
	// name of the policy and of the rule, such as gpu-nodes/default. It is
	// empty when no rule matched the node.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// State is Running, Succeeded or Stopped.
	// +required
	State DrainState `json:"state"`

	// StartTime is when the drain started. The timeouts of the pod policies
	// count from it.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// Devices are the devices of a partial drain: the devices of the open
	// failures, when the recovery of each of them is at the scope of a
	// device. The drain moves only the pods that use them. Empty for a drain
	// of the whole node. A failure that needs the whole node widens a partial
	// drain that runs to the whole node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Devices []EntitySelector `json:"devices,omitempty"`
}

// QuarantineStatus is what the quarantine stage applied to the node of an
// Incident: a later failure of the node only adds to it, and the end of the
// quarantine lifts only it. The stage records it at the end of each pass that
// changes the Node, with the condition Quarantined, in one write. It holds
// what the quarantine annotations of the Node hold in NVSentinel.
type QuarantineStatus struct {
	// Cordoned is true when the quarantine keeps the node cordoned.
	// +optional
	Cordoned bool `json:"cordoned,omitempty"`

	// CordonPreExisting is true when the node was cordoned before the
	// quarantine. The end of the quarantine does not uncordon it.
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
	// The end of the quarantine does not remove it.
	// +optional
	PreExisting bool `json:"preExisting,omitempty"`
}

// AppliedLabel is a label of a quarantine, with the priority and the order of
// the rule that set its value.
type AppliedLabel struct {
	// Key is the key of the label.
	// +required
	Key string `json:"key"`

	// Value is the value of the label.
	// +optional
	Value string `json:"value,omitempty"`

	// Priority is the priority of the rule that set the value. A later failure
	// of the node, of a rule with a lower priority, does not change it.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Order is the place of that rule among the rules of the policies, which
	// settles equal priorities.
	// +optional
	Order int32 `json:"order,omitempty"`
}

// +kubebuilder:object:root=true

// IncidentList is a list of Incidents.
type IncidentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []Incident `json:"items"`
}
