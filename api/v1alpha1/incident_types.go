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

// ScopeType is the scope of a recovery step or of an impact: the entity that it
// acts on. It is the ScopeType enum of the incident gRPC API.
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

// QuarantineFinalizer is the finalizer of the quarantine stage. It keeps a
// deleted Incident until the stage lifts its quarantine from the Node, or
// until the Node is gone. Thus the deletion of an Incident ends its
// quarantine, and leaves no quarantine on the node with no record.
const QuarantineFinalizer = "accelerator-health.node.x-k8s.io/quarantine"

// NodeConditionsFinalizer is the finalizer of the node condition controller.
// It keeps a deleted Incident until the controller removes the conditions of
// the Incident from the Node, or until the Node is gone.
const NodeConditionsFinalizer = "accelerator-health.node.x-k8s.io/node-conditions"

// TraceparentAnnotation holds a W3C trace context, as the value of the
// traceparent header. On an Incident, it is the context of its last change by
// the incident service. On a RemediationRequest, a ValidationRequest and the
// resources of a validation test, it is the context of the pass that created
// the object. A remediation plugin continues the trace of its request with
// the W3C TraceContext propagator of an OpenTelemetry SDK. With no tracing,
// the objects have no such annotation.
const TraceparentAnnotation = "accelerator-health.node.x-k8s.io/traceparent"

// An Incident has one condition type for each stage of the pipeline. The
// condition of a stage is its state: its status and its reason. The section
// of the stage in the status holds only the data of the stage. A stage reads
// the other stages only through their conditions, never through their
// sections.
//
// The observedGeneration of a condition is the generation of the Incident on
// which the stage decided. A stage acts only when the stage before it is done
// for the generation of the Incident. The drain acts while the quarantine
// holds the node, and the remediation after Drained Succeeded or Skipped. The
// validation acts after Remediated Succeeded, Skipped or Failed, and the
// release after Revalidated. Else the stage writes nothing. A stage that is
// done records its condition again for each new generation, with no new work.
//
// The policy of a stage is the section of the rule of the PipelinePolicies
// that decides. When no rule with the section matches, or the section has
// `enabled: false`, the stage writes nothing: no condition, no section, no
// object. The stages after it then write nothing either.
const (
	// ConditionQuarantined reports the quarantine: the cordon, the taints and
	// the labels that the quarantine stage applies to the Node. It is True
	// with the reason Succeeded while the quarantine holds the node. While
	// the quarantine holds, the stage applies again each part of it that
	// someone else removes from the Node. It can also be False with the
	// reason Paused (the hold until the validation), Unquarantined or
	// Skipped. The deletion of the Incident lifts the quarantine in all
	// cases: the condition is then False with the reason Unquarantined.
	ConditionQuarantined = "Quarantined"
	// ConditionDrained reports the drain of the workloads. The spec gives
	// the scope of the drain: the whole node, or the pods of the failed
	// devices. It is False with the reason InProgress while the drain runs.
	// It is True with the reason Succeeded after the drain of its scope, for
	// the generation of the condition.
	//
	// It is False with the reason Failed when the drain cannot run: for
	// example, the pod device mapper does not record a device kind. The pass
	// then fails and runs again. It can also be False with the reason
	// Skipped. The resolution of the failures does not stop a drain: it runs
	// to its end.
	ConditionDrained = "Drained"
	// ConditionRemediated reports the remediation. The stage acts only after
	// the drain is done for the generation. It records False with the reason
	// InProgress with its decision, before it creates the RemediationRequest,
	// and until the request ends. It is True with the reason Succeeded after
	// the request. It can also be False with the reason Failed or Skipped.
	ConditionRemediated = "Remediated"
	// ConditionRevalidated reports the validation of the node after its
	// failures are resolved. The stage acts after the remediation, from the
	// rule that decides on all the failures. With tests, it records False
	// with the reason InProgress with its decision, before it creates the
	// ValidationRequest, and until the request ends. It is True with the
	// reason Succeeded when the node passes its tests, or at once when the
	// rule names no test.
	//
	// It is False with the reason Failed when the node fails its tests, or
	// when its remediation failed, and the quarantine then holds the node.
	// It is False with the reason Skipped after a remediation that Skipped.
	// The quarantine stage releases the node only after Succeeded or Skipped.
	// The stage writes nothing while a failure is open.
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
	// ReasonPaused is the reason of Quarantined when the Incident is
	// resolved, and the quarantine holds the node until its validation ends.
	// The condition Revalidated of the revalidation stage tells the end.
	ReasonPaused = "Paused"
	// ReasonUnquarantined is the reason of Quarantined after the removal of
	// the quarantine: at the release, or after the deletion of the Incident.
	ReasonUnquarantined = "Unquarantined"
	// ReasonReleased is the reason of Remediated after the core releases the
	// node to the remediation plugin.
	ReasonReleased = "Released"
	// ReasonFailed is the reason of a stage that failed: the drain cannot
	// run, or the validation failed. For the remediation, the remediation
	// plugin refused the RemediationRequest or reported a failure, or the
	// stage cannot act on its target or has no action. After a remediation
	// that failed, the node gets no validation: Revalidated is Failed, and
	// the quarantine holds the node.
	ReasonFailed = "Failed"
	// ReasonSkipped is the reason of a stage whose policy turns it on, when
	// the failures were resolved before its work started: before the
	// quarantine applied, before the drain started, or before the stage
	// decided a remediation. It is also the reason of Revalidated after a
	// remediation that Skipped. The stage after it counts Skipped as done.
	ReasonSkipped = "Skipped"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster

// Incident is the open failures of an entity: a node or a node group. The
// incident service of the apiserver writes its spec from the reports of the
// health checks, the analyzers and the validators. The stages of the pipeline
// write their progress to its status. The node condition controller applies
// each type of failure to a condition of the Node with the same type, such as
// NodeFailed.
//
// An entity has at most one Incident. The type of a failure follows the scope
// of its recovery. For example, a device failure whose first recovery step
// acts on the whole node is a failure of the node. The incident service does
// not support node groups yet.
//
// When someone deletes an Incident, the quarantine stage lifts its quarantine
// from the Node. The node condition controller removes the conditions of the
// Incident from the Node. Each then removes its finalizer. The garbage
// collector then deletes the requests of the Incident. The TTL controller
// deletes an Incident whose Node is gone or replaced. It also deletes a
// resolved Incident whose quarantine was released or Skipped, and an
// Incident that is older than the TTL.
type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the open failures. Only the incident service writes it.
	// +optional
	Spec IncidentSpec `json:"spec,omitempty"`

	// Status is the progress of the pipeline.
	// +optional
	Status IncidentStatus `json:"status,omitempty"`
}

// IncidentSpec is the open failures of the entity of an Incident.
// +kubebuilder:validation:XValidation:rule="!has(oldSelf.nodeUID) || has(self.nodeUID) && self.nodeUID == oldSelf.nodeUID",message="nodeUID is immutable"
//
//nolint:lll // kubebuilder marker must stay on one line
type IncidentSpec struct {
	// Incidents are the failures of the entity. The type of a failure gives
	// the scope of its remediation: device, node or node group.
	// +optional
	Incidents []IncidentEntry `json:"incidents,omitempty"`

	// NodeUID is the UID of the Node when the incident service created the
	// Incident. The service sets it, and it does not change after that. A new
	// Node with the name of the Incident has another UID: the TTL controller
	// then deletes the Incident, because it belongs to the earlier Node. An
	// Incident of an earlier version of the service has no NodeUID until the
	// next write of the service.
	// +optional
	NodeUID types.UID `json:"nodeUID,omitempty"`
}

// IncidentEntry is one failure of the entity of an Incident.
type IncidentEntry struct {
	// Type is the kind of failure.
	// +required
	Type IncidentType `json:"type"`

	// Status is True while the failure is open, False after it is resolved,
	// and Unknown when its state is not known. A resolved entry keeps the
	// impact of its last failure: the entity, the reasons and the recovery
	// ladder.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`

	// LastTransitionTime is the last time that the status changed, as in a
	// condition. The incident service sets it only when it changes the
	// status: when the failure opens, and when it is resolved. Thus it gives
	// the age of an open failure. The rules of the policies do not read it: a
	// pass runs after a change, not at a time, so a rule on the time would not
	// run again when the time passes.
	// +optional
	LastTransitionTime *metav1.Time `json:"lastTransitionTime,omitempty"`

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
// failures are resolved. After a remediation that succeeded, the
// revalidation stage decides once, from the rule of the PipelinePolicies
// that matches all the failures of the spec. It runs the tests of the rule in
// one ValidationRequest. A rule that names no test passes the node at once.
// The quarantine stage releases the node only when the condition Revalidated
// is Succeeded or Skipped. It replaces the ValidationRequest of
// fault-quarantine of NVSentinel at the end of a quarantine. The condition
// Revalidated is its state.
type RevalidationStatus struct {
	// Request is the name of the ValidationRequest of the revalidation. It is
	// empty when the rule names no test: the node passes with no validation.
	// +optional
	Request string `json:"request,omitempty"`

	// RuleSet is the rule of the PipelinePolicies whose revalidation section
	// decided the tests: the name of the policy and of the rule, such as
	// gpu-nodes/default. It is the rule with the highest priority that
	// matches a failure of the spec after the resolution, a resolved failure
	// too.
	// +optional
	RuleSet string `json:"ruleSet,omitempty"`

	// Tests are the ValidationTests of the revalidation: the tests of the
	// revalidation section of the rule. They are empty when the rule names no
	// test. They replace the validation annotation of the Node in NVSentinel.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// StartTime is the time when the stage decided the validation, before it
	// created the ValidationRequest.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ObservedGeneration is the generation of the Incident when the stage
	// decided the validation.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: RemediationRecord
// NVSentinel: fault-remediation/pkg/annotation/annotation_interface.go: EquivalenceGroupState

// RemediationStatus is the remediation of the node of a drained Incident. The
// remediation stage decides it once, after the drain. It records the decision
// before it creates the RemediationRequest. A later change of the labels of
// the node then does not change the decision. After a restart, the stage finds
// the request by the recorded name. It replaces the fault-remediation status
// and the remediation state annotation of NVSentinel. The condition Remediated
// is the state of the remediation.
type RemediationStatus struct {
	// RuleSet is the rule of the PipelinePolicies whose remediation section
	// decided the remediation: the name of the policy and of the rule, such
	// as gpu-nodes/default.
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

	// StartTime is the time when the stage decided the remediation, before
	// it created the RemediationRequest.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// ObservedGeneration is the generation of the Incident when the stage
	// decided the remediation. A later generation keeps the decision.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: NodeDrainerStatus
// NVSentinel: store-client/api/v1alpha1/nodehealth_types.go: DrainRecord

// DrainStatus is the drain of the node of a quarantined Incident. The drain
// stage decides it once, when the drain starts. It records the decision
// before it moves a pod. A change of the labels of the node or of the
// failures during the drain then does not change the rule of the decision. It
// replaces the node-drainer status of NVSentinel. The condition Drained is the
// state of the drain.
type DrainStatus struct {
	// RuleSet is the rule of the PipelinePolicies whose drain section decided
	// the drain: the name of the policy and of the rule, such as
	// gpu-nodes/default.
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

	// ObservedGeneration is the generation of the Incident when the stage
	// decided the drain.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
}

// QuarantineStatus is what the quarantine stage applied to the node of an
// Incident. A later failure only adds to it, and the end of the quarantine
// removes only what it holds. The stage writes it with the condition
// Quarantined, after each pass that changes the quarantine. While the
// quarantine holds, the stage applies it again when someone else removes a
// part of it from the Node. It replaces the quarantine annotations of the
// Node in NVSentinel. A quarantine that applies nothing, for example for a
// taint that the node has with another value, holds the node with an empty
// section.
type QuarantineStatus struct {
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
	// The end of the quarantine does not remove it.
	// +optional
	PreExisting bool `json:"preExisting,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: AppliedLabel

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
