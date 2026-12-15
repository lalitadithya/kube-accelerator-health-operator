package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LifecycleTrigger is when a rule of a LifecyclePolicy runs its tests.
// +kubebuilder:validation:Enum=Periodic;NewNode;Preflight;Postflight
type LifecycleTrigger string

const (
	// LifecycleTriggerPeriodic runs the tests on the idle nodes that the rule
	// matches, at the interval of the rule. The test pods have a low
	// priority, so that workloads can preempt them.
	LifecycleTriggerPeriodic LifecycleTrigger = "Periodic"
	// LifecycleTriggerNewNode runs the tests on the nodes that join the
	// cluster and that the rule matches, in batches, before they accept
	// workloads.
	LifecycleTriggerNewNode LifecycleTrigger = "NewNode"
	// LifecycleTriggerPreflight runs the tests in the pods of a workload that
	// the rule matches, before the workload starts.
	LifecycleTriggerPreflight LifecycleTrigger = "Preflight"
	// LifecycleTriggerPostflight runs the tests on the hardware of a workload
	// that the rule matches and that failed, after the workload released it.
	LifecycleTriggerPostflight LifecycleTrigger = "Postflight"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// LifecyclePolicy decides when the core validates nodes outside of an
// incident: periodically on idle nodes, on the nodes that join the cluster,
// and before and after workloads. Each rule has a trigger, the nodes or the
// pods that it selects, and the tests that it runs. The lifecycle controller
// reads the LifecyclePolicies when it starts.
//
// For each trigger, the rule with the highest priority that matches a node or
// a pod decides. For equal priorities, the first rule by the name of its
// policy and its place in the policy wins. There is no cluster-wide
// configuration and no default: what a rule does not say does not happen.
// When no rule matches, the trigger runs no test. A rule with no
// gangDiscovery coordinates no gang, and a rule with no schedulingGate lifts
// no gate.
//
// It holds the lifecycle rules of the design document, with the new node
// validation, the readiness criteria and the scheduling gate of the
// lifecycle-manager of NVSentinel, and the gang discovery and the gang
// coordination of its preflight. The cluster-wide configuration of NVSentinel
// and its PreflightConfigs become the rules.
type LifecyclePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules.
	// +optional
	Spec LifecyclePolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy.
	// +optional
	Status PolicyStatus `json:"status,omitempty"`
}

// LifecyclePolicySpec is the rules of a LifecyclePolicy.
type LifecyclePolicySpec struct {
	// Rules decide when to run tests outside of an incident.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []LifecycleRule `json:"rules,omitempty"`
}

// LifecycleRule runs tests on the nodes or the pods that it matches, at its
// trigger. The rules of the triggers Periodic and NewNode match nodes, with
// Node rules. The rules of the triggers Preflight and Postflight match the
// pods of workloads, with Pod rules.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind == (self.trigger in ['Periodic', 'NewNode'] ? 'Node' : 'Pod'))) && (!has(self.match.any) || self.match.any.all(r, r.kind == (self.trigger in ['Periodic', 'NewNode'] ? 'Node' : 'Pod')))",message="the rules of Periodic and NewNode match nodes with Node rules, and the rules of Preflight and Postflight match pods with Pod rules"
// +kubebuilder:validation:XValidation:rule="has(self.interval) == (self.trigger == 'Periodic')",message="set interval with the trigger Periodic, and only with it"
// +kubebuilder:validation:XValidation:rule="!has(self.batchPeriod) || self.trigger == 'NewNode'",message="batchPeriod applies only to the trigger NewNode"
// +kubebuilder:validation:XValidation:rule="(!has(self.readinessCriteria) && !has(self.groupBy)) || self.trigger in ['Periodic', 'NewNode']",message="readinessCriteria and groupBy apply only to the triggers Periodic and NewNode"
// +kubebuilder:validation:XValidation:rule="!has(self.gangDiscovery) || self.trigger in ['Preflight', 'Postflight']",message="gangDiscovery applies only to the triggers Preflight and Postflight"
// +kubebuilder:validation:XValidation:rule="!has(self.schedulingGate) || self.trigger == 'NewNode'",message="schedulingGate applies only to the trigger NewNode"
type LifecycleRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority orders the rules of a trigger: the rule with the highest
	// priority that matches wins.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the nodes or the pods of the rule: Node rules for the
	// triggers Periodic and NewNode, and Pod rules for the triggers Preflight
	// and Postflight.
	// +required
	Match Match `json:"match"`

	// Trigger is when the rule runs its tests: Periodic, NewNode, Preflight or
	// Postflight.
	// +required
	Trigger LifecycleTrigger `json:"trigger"`

	// Tests are the ValidationTests that the rule runs.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +required
	Tests []ValidationTestReference `json:"tests"`

	// ReadinessCriteria must all be true on a node before a test starts on
	// it. A node that stops meeting them during a test fails the test. With
	// the triggers Periodic and NewNode only.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	ReadinessCriteria []ReadinessCriterion `json:"readinessCriteria,omitempty"`

	// GroupBy is a node label that groups the nodes: the rule runs its tests
	// once on each group, such as the nodes of a rack, rather than on each
	// node. With the triggers Periodic and NewNode only.
	// +kubebuilder:validation:MaxLength=317
	// +optional
	GroupBy string `json:"groupBy,omitempty"`

	// Interval is the time between two runs of the tests on a node or a
	// group. With the trigger Periodic, which requires it.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1h')",message="must be at least 1h"
	// +optional
	Interval *metav1.Duration `json:"interval,omitempty"`

	// BatchPeriod is how long the core collects the new nodes into one
	// ValidationRequest. With the trigger NewNode. With no batchPeriod, each
	// new node gets a ValidationRequest of its own when it matches.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('1h')",message="must be more than 0s and at most 1h"
	// +optional
	BatchPeriod *metav1.Duration `json:"batchPeriod,omitempty"`

	// SchedulingGate is the gate that keeps workloads off the new nodes until
	// their tests pass: the core removes it from each node whose tests pass,
	// and the test pods tolerate it. Another process, such as the provisioning
	// of the nodes, applies it. With the trigger NewNode. With no
	// schedulingGate, the core lifts nothing.
	// +optional
	SchedulingGate *SchedulingGate `json:"schedulingGate,omitempty"`

	// GangDiscovery is how the core finds the gang of a pod that the rule
	// matches: the pods of the workload that start together, so that a test
	// such as an all-reduce runs across them. It picks the scheduler of the
	// workloads. With the triggers Preflight and Postflight. With no
	// gangDiscovery, the pods of the rule are not coordinated as gangs.
	// +optional
	GangDiscovery *GangDiscovery `json:"gangDiscovery,omitempty"`
}

// SchedulingGate is the gate of the new nodes: their cordon, and taints.
// +kubebuilder:validation:XValidation:rule="(has(self.cordon) && self.cordon) || has(self.taints)",message="set cordon, taints, or both"
type SchedulingGate struct {
	// Cordon is true when the gate cordons the nodes: the core uncordons a
	// node when its tests pass.
	// +optional
	Cordon bool `json:"cordon,omitempty"`

	// Taints are the taints of the gate: the core removes them from a node
	// when its tests pass. A taint of the node that is not a gate, which a
	// test must tolerate, belongs in the template of the test.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Taints []GateTaint `json:"taints,omitempty"`
}

// GateTaint is a taint of a scheduling gate.
type GateTaint struct {
	// Key is the key of the taint.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=317
	// +required
	Key string `json:"key"`

	// Value is the value of the taint.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Value string `json:"value,omitempty"`

	// Effect is the effect of the taint: NoSchedule, PreferNoSchedule or
	// NoExecute.
	// +kubebuilder:validation:Enum=NoSchedule;PreferNoSchedule;NoExecute
	// +required
	Effect corev1.TaintEffect `json:"effect"`
}

// ReadinessCriterion is a named CEL expression that a node must meet before a
// test starts on it.
type ReadinessCriterion struct {
	// Name identifies the criterion in the logs and in the conditions.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Expression is a CEL expression that returns a bool. It reads the Node,
	// with its status, as the variable node, and the ResourceSlices of the
	// node as the variable resourceSlices, for example
	// resourceSlices.exists(s, s.spec.driver == 'gpu.nvidia.com').
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Expression string `json:"expression"`
}

// GangDiscoveryType is the scheduler that forms the gangs of the workloads.
// +kubebuilder:validation:Enum=Kubernetes;PodGroup
type GangDiscoveryType string

const (
	// GangDiscoveryKubernetes is the gangs of native Kubernetes: the PodGroup
	// API from Kubernetes 1.36, or else the Workload API of Kubernetes 1.35.
	GangDiscoveryKubernetes GangDiscoveryType = "Kubernetes"
	// GangDiscoveryPodGroup is a scheduler that keeps its gangs in a PodGroup
	// custom resource, such as Volcano or KAI.
	GangDiscoveryPodGroup GangDiscoveryType = "PodGroup"
)

// GangDiscovery picks the scheduler that forms the gangs of the workloads,
// and how long the tests of a pod wait for the other pods of its gang. A
// PodGroup scheduler needs name, podGroupGVR, minCountExpr, and annotationKeys
// or labelKeys. Native Kubernetes takes none of them.
// +kubebuilder:validation:XValidation:rule="(self.type == 'PodGroup') == (has(self.name) && has(self.podGroupGVR) && has(self.minCountExpr))",message="a PodGroup scheduler needs name, podGroupGVR and minCountExpr, and native Kubernetes takes none of them"
// +kubebuilder:validation:XValidation:rule="(self.type == 'PodGroup') == (has(self.annotationKeys) || has(self.labelKeys))",message="a PodGroup scheduler needs annotationKeys or labelKeys, and native Kubernetes takes none of them"
// +kubebuilder:validation:XValidation:rule="self.type == 'PodGroup' || (!has(self.name) && !has(self.podGroupGVR) && !has(self.minCountExpr))",message="native Kubernetes takes no name, podGroupGVR or minCountExpr"
type GangDiscovery struct {
	// Type is the scheduler that forms the gangs: Kubernetes, for the gangs of
	// native Kubernetes, or PodGroup, for a scheduler that keeps its gangs in
	// a PodGroup custom resource.
	// +required
	Type GangDiscoveryType `json:"type"`

	// Timeout is how long the tests of a pod wait for the other pods of its
	// gang to start. It is the gang coordination timeout of the preflight of
	// NVSentinel.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('1h')",message="must be from 1m to 1h"
	// +required
	Timeout metav1.Duration `json:"timeout"`

	// Name is the name of the scheduling system, such as volcano. It is the
	// prefix of the gang IDs, and names the scheduling system in the logs.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Name string `json:"name,omitempty"`

	// AnnotationKeys are the pod annotations that name the PodGroup of the
	// pod, in the order that the core reads them.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	AnnotationKeys []string `json:"annotationKeys,omitempty"`

	// LabelKeys are the pod labels that name the PodGroup of the pod, which
	// the core reads after the annotations.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	LabelKeys []string `json:"labelKeys,omitempty"`

	// PodGroupGVR is the resource of the PodGroups of the scheduler.
	// +optional
	PodGroupGVR *GroupVersionResource `json:"podGroupGVR,omitempty"`

	// MinCountExpr is a CEL expression that reads the PodGroup as the
	// variable podGroup, and returns the smallest number of pods of the gang,
	// such as podGroup.spec.minMember.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	MinCountExpr string `json:"minCountExpr,omitempty"`
}

// GroupVersionResource is the resource of a custom resource definition.
type GroupVersionResource struct {
	// Group is the API group of the resource, such as scheduling.volcano.sh.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +required
	Group string `json:"group"`

	// Version is the API version of the resource, such as v1beta1.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Version string `json:"version"`

	// Resource is the plural name of the resource, such as podgroups.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Resource string `json:"resource"`
}

// +kubebuilder:object:root=true

// LifecyclePolicyList is a list of LifecyclePolicies.
type LifecyclePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []LifecyclePolicy `json:"items"`
}
