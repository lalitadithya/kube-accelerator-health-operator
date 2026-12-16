package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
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

// QuarantineFinalizer is the finalizer of the quarantine stage. It keeps an
// Incident until its quarantine ends, so that a deleted Incident does not leave
// a quarantine on its node with no record.
const QuarantineFinalizer = "accelerator-health.node.x-k8s.io/quarantine"

// The condition types of an Incident, one for each stage of the pipeline. The
// condition of a stage is its state: its status and its reason. The section of
// the stage in the status holds only the data of the stage.
const (
	// ConditionQuarantined reports the quarantine: a DRA device taint, or a
	// cordon or a taint of the Node. True with the reason Succeeded while the
	// quarantine holds the node; False with the reason Paused while the
	// release waits for the validation of the node; False with the reason
	// Unquarantined after the release; False with the reason Cancelled after
	// someone else uncordoned the node or removed a taint of the quarantine;
	// False with the reason NodeDeleted after the Node of the quarantine was
	// deleted; False with the reason Stopped when no rule of the
	// QuarantinePolicies matches an open failure.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained reports the drain of the workloads: False with the
	// reason InProgress while the drain runs, True with the reason Succeeded
	// after it, False with the reason Stopped when no drain runs, or False
	// with the reason Cancelled when the failures of the node are resolved or
	// the quarantine ends while the drain runs.
	ConditionDrained = "Drained"
	// ConditionRemediated reports the remediation: False with the reason
	// Pending when the stage decided the remediation and creates its
	// RemediationRequest next, False with the reason InProgress while the
	// request runs, True with the reason Succeeded after it, False with the
	// reason Failed or Stopped, or False with the reason Cancelled when the
	// failures of the node are resolved or the quarantine ends while the
	// remediation is Pending or InProgress.
	ConditionRemediated = "Remediated"
	// ConditionRevalidated reports the validation of the node after its
	// failures are resolved: False with the reason InProgress while the
	// ValidationRequest runs, True with the reason Succeeded when the node
	// passed its tests, False with the reason Failed, False with the reason
	// Stopped when the node gets no validation, or False with the reason
	// Cancelled when the quarantine ends while the ValidationRequest runs.
	ConditionRevalidated = "Revalidated"
)

// The reasons of the conditions of an Incident.
const (
	// ReasonSucceeded is the reason of a stage that completed: the quarantine
	// was applied, or the drain, the remediation or the validation completed.
	ReasonSucceeded = "Succeeded"
	// ReasonInProgress is the reason of a stage in progress: the node is being
	// drained, the RemediationRequest of the remediation runs, or the
	// ValidationRequest of the validation runs.
	ReasonInProgress = "InProgress"
	// ReasonPending is the reason of Remediated when the stage decided the
	// remediation, and creates its RemediationRequest next.
	ReasonPending = "Pending"
	// ReasonCancelled is the reason of Quarantined after someone else
	// uncordoned the node, or removed a taint of the quarantine: the
	// quarantine ends. The failures that are open then do not quarantine the
	// node again until the Incident is resolved. It is also the reason of
	// Drained and Remediated when the failures of the node are resolved while
	// the stage is in progress, and of Drained, Remediated and Revalidated
	// when the quarantine ends while the stage is in progress: the stage
	// stops, and its message says why.
	ReasonCancelled = "Cancelled"
	// ReasonNodeDeleted is the reason of Quarantined after someone deleted
	// the Node of the quarantine, or created a new Node with its name: the
	// quarantine ends with no change to the Node, and the other stages stop
	// and delete their requests. As after a cancel, the failures that are
	// open then do not quarantine the node again until the Incident is
	// resolved.
	ReasonNodeDeleted = "NodeDeleted"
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
	// ReasonStopped is the reason of a stage that does not act. It is the
	// reason of Quarantined when no rule of the QuarantinePolicies matches an
	// open failure, and of Drained when a rule of the DrainPolicies stops the
	// drain, or no rule matches the node. It is the reason of Remediated when
	// a rule of the RemediationPolicies stops the remediation, when no rule
	// matches, or when no open failure inside the drain starts its recovery
	// ladder with an action: the node stays quarantined, and is not
	// remediated. A remediation that no rule stopped is decided again when
	// the failures of the node change. It is the reason of Revalidated when
	// the node gets no validation: no rule with tests matched its failures,
	// its drain was not a full drain, or someone deleted its
	// ValidationRequest.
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
// 14 days with no activity. The finalizer of the quarantine stage keeps a
// deleted Incident until its quarantine ends. Node conditions keep the health
// of the nodes for dashboards and alerts.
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
// failures are resolved. When the failures are resolved after a full drain,
// the remediation stage runs the tests that the quarantine kept in one
// ValidationRequest. A node with no test, or with no full drain, gets no
// validation. The quarantine stage releases the node when no
// ValidationRequest of the node is unfinished or failed. It replaces the
// ValidationRequest that the fault-quarantine of NVSentinel creates when the
// quarantine of a node ends, and the validation session of the Node of its
// lifecycle-manager. The condition Revalidated is the state of the
// revalidation.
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

	// StartTime is when the ValidationRequest was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// RemediationStatus is the remediation of the node of a drained Incident. The
// remediation stage decides it once, after the drain, and records the
// decision before it creates the RemediationRequest, so that a change of the
// labels of the node does not change it, and a restart finds the request by
// its name. It holds what the fault-remediation section of the status of a
// NodeHealth object, and the remediation state annotation of the Node, hold
// in NVSentinel. The condition Remediated is the state of the remediation.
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

	// Target is the entity that the action acts on: the node, or a device of
	// the node for a recovery at the scope of a device. It is inside the
	// drain: a partial drain lets the stage remediate only its devices.
	// +optional
	Target *EntitySelector `json:"target,omitempty"`

	// Request is the name of the RemediationRequest of the remediation.
	// +optional
	Request string `json:"request,omitempty"`

	// StartTime is when the RemediationRequest was created.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`
}

// DrainStatus is the drain of the node of a quarantined Incident. The drain
// stage decides it once, when the drain starts, and records the decision
// before it moves any pod, so that a change of the labels of the node during
// the drain does not change it. It holds what the node-drainer section of the
// status of a NodeHealth object holds in NVSentinel. The condition Drained is
// the state of the drain.
type DrainStatus struct {
	// RuleSet is the rule of the DrainPolicies that decided the drain: the
	// name of the policy and of the rule, such as gpu-nodes/default. It is
	// empty when no rule matched the node.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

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
// what the quarantine annotations of the Node hold in NVSentinel. A quarantine
// whose rules apply nothing to the node, such as a taint whose key and effect
// the node has with another value, holds the node all the same.
type QuarantineStatus struct {
	// NodeUID is the UID of the Node of the quarantine. A Node with the name
	// of the Incident and another UID is a new node: the quarantine ends.
	// +optional
	NodeUID types.UID `json:"nodeUID,omitempty"`

	// Tests are the ValidationTests of each rule of the RemediationPolicies
	// that matched a failure of the quarantine, the first 16 in order. They
	// stay after the failure is resolved. The node runs them after all its
	// failures are resolved, when its drain moved the pods of the whole node.
	// It is the validation annotation of the Node in NVSentinel.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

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
