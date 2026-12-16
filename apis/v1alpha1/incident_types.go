package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// IncidentType is the kind of a failure of an Incident. The type gives the
// scope of the remediation: a device, a node or a node group.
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

// QuarantineFinalizer is the finalizer of the quarantine stage. It keeps an
// Incident until its quarantine ends, so that a deleted Incident does not
// leave a quarantine on its node with no record.
const QuarantineFinalizer = "accelerator-health.node.x-k8s.io/quarantine"

// An Incident has one condition type for each stage of the pipeline. The
// condition of a stage is its state: its status and its reason. The section
// of the stage in the status holds only the data of the stage.
const (
	// ConditionQuarantined reports the quarantine: the cordon, the taints and
	// the labels that the quarantine stage applies to the Node. It is True
	// with the reason Succeeded while the quarantine holds the node. It can
	// also be False with the reason Paused, Unquarantined, Cancelled,
	// NodeDeleted or Stopped.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained reports the drain of the workloads. It is False with
	// the reason InProgress while the drain runs, and True with the reason
	// Succeeded after the drain. It can also be False with the reason Stopped
	// or Cancelled.
	ConditionDrained = "Drained"
	// ConditionRemediated reports the remediation. It is False with the
	// reason Pending before the stage creates the RemediationRequest, and
	// with the reason InProgress while the request runs. It is True with the
	// reason Succeeded after the request. It can also be False with the
	// reason Failed, Stopped or Cancelled.
	ConditionRemediated = "Remediated"
	// ConditionRevalidated reports the validation of the node after its
	// failures are resolved. It is False with the reason InProgress while the
	// ValidationRequest runs, and True with the reason Succeeded when the
	// node passes its tests. It can also be False with the reason Failed,
	// Stopped or Cancelled.
	ConditionRevalidated = "Revalidated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed: the quarantine
	// stage applied the quarantine, or the drain, the remediation or the
	// validation completed.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage that runs: the drain moves
	// the pods, or the RemediationRequest or the ValidationRequest runs.
	ReasonInProgress = "InProgress"
	// ReasonPending is the reason of Remediated when the stage decided the
	// remediation, and creates its RemediationRequest next.
	ReasonPending = "Pending"
	// ReasonCancelled is the reason of Quarantined after someone else
	// uncordons the node or removes a taint of the quarantine. The quarantine
	// then ends. The failures that are open at that time do not quarantine
	// the node again until the Incident is resolved. It is also the reason of
	// a stage that stops before it completes. Drained and Remediated stop
	// when the failures of the node are resolved. Drained, Remediated and
	// Revalidated stop when the quarantine ends. The message of the condition
	// gives the cause.
	ReasonCancelled = "Cancelled"
	// ReasonNodeDeleted is the reason of Quarantined after someone deletes the
	// Node of the quarantine, or creates a new Node with its name. The
	// quarantine ends with no change to the Node, and the other stages stop
	// and delete their requests. As with Cancelled, the failures that are open
	// at that time do not quarantine the node again until the Incident is
	// resolved.
	ReasonNodeDeleted = "NodeDeleted"
	// ReasonPaused is the reason of Quarantined when the Incident is resolved,
	// but the quarantine stays until the validation of the node ends.
	ReasonPaused = "Paused"
	// ReasonUnquarantined is the reason of Quarantined after the removal of
	// the quarantine.
	ReasonUnquarantined = "Unquarantined"
	// ReasonReleased is the reason of Remediated after the core releases the
	// node to the remediation plugin.
	ReasonReleased = "Released"
	// ReasonFailed is the reason of a stage that failed: the remediation
	// plugin reported a failure, or the validation failed.
	ReasonFailed = "Failed"
	// ReasonStopped is the reason of a stage that does not act:
	//
	//   - Quarantined: no rule of the QuarantinePolicies matches an open
	//     failure.
	//   - Drained: a rule of the DrainPolicies stops the drain, or no rule
	//     matches the node.
	//   - Remediated: a rule of the RemediationPolicies stops the remediation,
	//     or no rule matches. It is also the reason when no open failure in
	//     the drain has a recovery ladder that starts with an action. The node
	//     stays quarantined. When no rule stopped the remediation, the stage
	//     decides again after a change of the failures of the node.
	//   - Revalidated: the node gets no validation. No rule with tests matched
	//     its failures, its drain was not a full drain, or someone deleted its
	//     ValidationRequest.
	ReasonStopped = "Stopped"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// Incident is the open failures of an entity: a node or a node group. The
// router writes its spec from the reports of the health checks, the analyzers
// and the validators. The stages of the pipeline write their progress to its
// status.
//
// An entity has at most one Incident. The type of a failure follows the scope
// of its recovery. For example, a device failure whose first recovery step
// acts on the whole node is a failure of the node. The router does not
// support node groups yet.
//
// The finalizer of the quarantine stage keeps a deleted Incident until its
// quarantine ends. The core does not delete Incidents yet.
type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the open failures. Only the router writes it.
	// +optional
	Spec IncidentSpec `json:"spec,omitempty"`

	// Status is the progress of the pipeline.
	// +optional
	Status IncidentStatus `json:"status,omitempty"`
}

// IncidentSpec is the open failures of the entity of an Incident.
type IncidentSpec struct {
	// Incidents are the failures of the entity. The type of a failure gives
	// the scope of its remediation: device, node or node group.
	// +optional
	Incidents []IncidentEntry `json:"incidents,omitempty"`
}

// IncidentEntry is one failure of the entity of an Incident.
type IncidentEntry struct {
	// Type is the kind of failure.
	// +required
	Type IncidentType `json:"type"`

	// Status is True while the failure is open, False after it is resolved,
	// and Unknown when its state is not known.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`

	// Message is a human-readable description of the failure.
	// +optional
	Message string `json:"message,omitempty"`

	// Impact is the entities that the failure impacts. A node has a limited
	// number of entities that can fail.
	// +optional
	Impact []Impact `json:"impact,omitempty"`
}

// Impact is one entity that a failure impacts, and the recovery that the
// reporters suggest for it.
type Impact struct {
	// Selector selects the impacted entity.
	// +required
	Selector EntitySelector `json:"selector"`

	// RecoveryLadder is the recovery steps that the reporters suggest, the
	// preferred step first.
	// +optional
	RecoveryLadder []RecoveryStep `json:"recoveryLadder,omitempty"`

	// Reasons are the reasons of the failure that the reporters gave, in
	// PascalCase, such as ThermalLimitReached.
	// +optional
	Reasons []string `json:"reasons,omitempty"`
}

// EntitySelector selects an entity: a device, a node or a node group.
type EntitySelector struct {
	// Kind is the kind of the entity: a device kind such as GPU, Node, or
	// NodeGroup.
	// +required
	Kind string `json:"kind"`

	// Match identifies the entity of its kind. It is the ID of a device, the
	// name of a node, or the label of a node group, such as `rack=rack-10`.
	// +optional
	Match string `json:"match,omitempty"`
}

// RecoveryStep is one step of a recovery ladder.
type RecoveryStep struct {
	// Scope is the scope of the recovery. It can differ from the scope of the
	// impact.
	// +optional
	Scope ScopeType `json:"scope,omitempty"`

	// Action is the recovery action that the reporters suggest, such as RESET
	// or REBOOT.
	// +optional
	Action string `json:"action,omitempty"`
}

// IncidentStatus is the progress of the pipeline with an Incident. Each stage
// of the pipeline sets its own condition.
type IncidentStatus struct {
	// Conditions are the states of the stages of the pipeline: Quarantined,
	// Drained, Remediated and Revalidated.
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

	// Revalidation is the validation of the node after its failures are
	// resolved.
	// +optional
	Revalidation *RevalidationStatus `json:"revalidation,omitempty"`
}

// RevalidationStatus is the validation of the node of an Incident after its
// failures are resolved. After a drain of the whole node, the remediation
// stage runs the tests that the quarantine kept, in one ValidationRequest. A
// node with no test, or with no drain of the whole node, gets no validation.
// The quarantine stage releases the node when no ValidationRequest of the
// node is unfinished or failed. It replaces the ValidationRequest that
// fault-quarantine of NVSentinel creates at the end of a quarantine. The
// condition Revalidated is the state of the revalidation.
type RevalidationStatus struct {
	// Request is the name of the ValidationRequest of the revalidation. It is
	// empty when the node gets no validation.
	// +optional
	Request string `json:"request,omitempty"`

	// Tests are the ValidationTests of the revalidation: the tests that the
	// quarantine kept.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// StartTime is the time when the stage created the ValidationRequest.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// RemediationStatus is the remediation of the node of a drained Incident. The
// remediation stage decides it once, after the drain. It records the decision
// before it creates the RemediationRequest. A later change of the labels of
// the node then does not change the decision. After a restart, the stage finds
// the request by the recorded name. It replaces the fault-remediation status
// and the remediation state annotation of NVSentinel. The condition Remediated
// is the state of the remediation.
type RemediationStatus struct {
	// RuleSet is the rule of the RemediationPolicies that decided the
	// remediation: the name of the policy and of the rule, such as
	// gpu-nodes/default. It is empty when no rule matched.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// Action is the recovery action: the first step of the recovery ladder
	// of the failure that the rule matched.
	// +optional
	Action string `json:"action,omitempty"`

	// Target is the entity of the action: the node, or a device of the node
	// for a recovery at the scope of a device. It is inside the drain: after a
	// partial drain, the stage remediates only the devices of the drain.
	// +optional
	Target *EntitySelector `json:"target,omitempty"`

	// Request is the name of the RemediationRequest of the remediation.
	// +optional
	Request string `json:"request,omitempty"`

	// StartTime is the time when the stage created the RemediationRequest.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// DrainStatus is the drain of the node of a quarantined Incident. The drain
// stage decides it once, when the drain starts. It records the decision
// before it moves a pod. A change of the labels of the node during the drain
// then does not change the decision. It replaces the node-drainer status of
// NVSentinel. The condition Drained is the state of the drain.
type DrainStatus struct {
	// RuleSet is the rule of the DrainPolicies that decided the drain: the
	// name of the policy and of the rule, such as gpu-nodes/default. It is
	// empty when no rule matched the node.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// StartTime is the time when the drain started. The timeouts of the pod
	// policies count from it.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// Devices are the devices of a partial drain. The drain is partial when
	// the recovery of each open failure is at the scope of a device. It then
	// moves only the pods that use these devices. Devices is empty for a
	// drain of the whole node. A new failure that needs the whole node widens
	// a partial drain to the whole node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=atomic
	// +optional
	Devices []EntitySelector `json:"devices,omitempty"`
}

// QuarantineStatus is what the quarantine stage applied to the node of an
// Incident. A later failure of the node only adds to it, and the end of the
// quarantine removes only what it holds. The stage writes it together with
// the condition Quarantined, after each pass that changes the Node. It
// replaces the quarantine annotations of the Node in NVSentinel. A quarantine
// holds the node also when its rules apply nothing to the node. An example is
// a taint whose key and effect the node already has, with another value.
type QuarantineStatus struct {
	// NodeUID is the UID of the Node of the quarantine. A Node with the name
	// of the Incident and another UID is a new node: the quarantine ends.
	// +optional
	NodeUID types.UID `json:"nodeUID,omitempty"`

	// Tests are the ValidationTests of the rules of the RemediationPolicies
	// that matched a failure of the quarantine: the first 16, in order. They
	// stay after the failure is resolved. The node runs them when all its
	// failures are resolved, after a drain of the whole node. They replace
	// the validation annotation of the Node in NVSentinel.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// Cordoned is true when the quarantine keeps the node cordoned.
	// +optional
	Cordoned bool `json:"cordoned,omitempty"`

	// CordonPreExisting is true when the node had a cordon before the
	// quarantine. The end of the quarantine does not uncordon the node.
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

	// Priority is the priority of the rule that set the value. At a later
	// failure of the node, a rule with a lower priority does not change the
	// value.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Order is the place of the rule among the rules of all the policies. It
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
