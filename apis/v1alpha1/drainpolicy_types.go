package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// DrainPolicy decides how the workloads leave a quarantined node before the
// core remediates it.
//
// Of the rules of all the DrainPolicies, the rule with the highest priority
// that matches the node decides its drain. For equal priorities, the first
// rule wins, in the order of the policy names and of the rules in each policy.
// The decision holds until the drain ends. When no rule matches, or the rule
// has no pod policy, the core does not drain or remediate the node. The node
// stays quarantined.
//
// The core never moves the pods of DaemonSets or mirror pods. It does not wait
// for a pod that is not ready for more than 5 minutes. For a recovery at the
// scope of a device, the drain moves only the pods that use the device.
type DrainPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules.
	// +optional
	Spec DrainPolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy.
	// +optional
	Status PolicyStatus `json:"status,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig

// DrainPolicySpec is the rules of a DrainPolicy.
type DrainPolicySpec struct {
	// Rules decide the drain of a node.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []DrainRule `json:"rules,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/rule_sets.go: DrainRuleSet

// DrainRule decides the drain of the nodes that it matches.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind == 'Node')) && (!has(self.match.any) || self.match.any.all(r, r.kind == 'Node'))",message="match can use only Node rules: the drain of a node is decided once"
//
//nolint:lll // kubebuilder marker must stay on one line
type DrainRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority orders the rules: the rule with the highest priority that
	// matches wins.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the nodes of the rule. It can read only the Node.
	// +required
	Match Match `json:"match"`

	// PodScope is which pods a drain of the whole node moves. The default is
	// All.
	// +kubebuilder:default=All
	// +optional
	PodScope PodScope `json:"podScope,omitempty"`

	// PodPolicies decide how each pod leaves the node: the first pod policy
	// that selects the pod decides. A pod that no pod policy selects stays on
	// the node, and the drain does not wait for it.
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	PodPolicies []PodPolicy `json:"podPolicies,omitempty"`
}

// PodScope is which pods of a node a drain of the whole node moves.
// +kubebuilder:validation:Enum=All;DevicePods
type PodScope string

const (
	// PodScopeAll moves the pods that the pod policies select.
	PodScopeAll PodScope = "All"
	// PodScopeDevicePods moves only the pods that use an accelerator device of
	// the node, of the kinds that the knowledge plugins declare. The other
	// pods, such as the infrastructure services, stay on the node. The core
	// does not support it yet: the drain controller does not start with it.
	PodScopeDevicePods PodScope = "DevicePods"
)

// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodDrainPolicy

// PodPolicy decides how the pods that it selects leave the node. It selects
// the pods that match all of its selectors. A pod policy with no selector
// selects every pod.
// +kubebuilder:validation:XValidation:rule="self.mode == 'DeleteAfterTimeout' ? has(self.timeout) : !has(self.timeout)",message="set timeout with the mode DeleteAfterTimeout, and only with it"
//
//nolint:lll // kubebuilder marker must stay on one line
type PodPolicy struct {
	// Namespaces are glob patterns of the namespaces of the pods, such as
	// `training-*`. With no namespace, the pod policy selects all the
	// namespaces.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// PodSelector selects the pods by their labels.
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`

	// OwnerKinds are the kinds of the controller of the pod, as its owner
	// reference names them, such as StatefulSet or Job. A pod without a
	// controller matches none.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	OwnerKinds []string `json:"ownerKinds,omitempty"`

	// Mode is how the pods leave the node.
	// +required
	Mode DrainMode `json:"mode"`

	// Timeout is how long DeleteAfterTimeout waits before it deletes the pods
	// that are left, from the start of the drain. It is at least 1m.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m')",message="must be at least 1m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/config.go: EvictMode

// DrainMode is how pods leave a node.
// +kubebuilder:validation:Enum=Evict;EvictionRequest;WaitForCompletion;DeleteAfterTimeout;External;Skip
type DrainMode string

// NVSentinel: node-drainer/pkg/config/config.go: ModeImmediateEvict
const (
	// DrainModeEvict evicts the pods with the Eviction API, which respects
	// their PodDisruptionBudgets and their grace periods. It suits stateless
	// pods that restart quickly on another node.
	DrainModeEvict DrainMode = "Evict"
	// DrainModeEvictionRequest asks the controllers of the pods to move them
	// with the EvictionRequest API of Kubernetes. The controllers can then
	// checkpoint or migrate the workload first. It needs that API in the
	// cluster. The core does not support it yet: the drain controller does
	// not start with it.
	DrainModeEvictionRequest DrainMode = "EvictionRequest"
	// DrainModeWaitForCompletion does not evict the pods: it waits, with no
	// deadline, until they exit. It suits Jobs and batch pods. A pod that
	// never exits, such as the pod of a Deployment, blocks the drain.
	DrainModeWaitForCompletion DrainMode = "WaitForCompletion"
	// DrainModeDeleteAfterTimeout waits until the pods exit, and deletes the
	// pods that are left after the timeout of the pod policy. It suits the
	// training jobs that need time for a checkpoint.
	DrainModeDeleteAfterTimeout DrainMode = "DeleteAfterTimeout"
	// DrainModeExternal gives the pods to a drain plugin, such as the Slinky
	// drainer for the nodes of a Slurm cluster. The core creates one
	// DrainRequest for the node, with these pods. It waits until the plugin
	// sets the condition DrainComplete of the request to True. The core does
	// not support it yet: the drain controller does not start with it.
	DrainModeExternal DrainMode = "External"
	// DrainModeSkip leaves the pods on the node, and the drain does not wait
	// for them. Use it, for example, for the pods of the system namespaces,
	// in a pod policy before a pod policy that selects every pod.
	DrainModeSkip DrainMode = "Skip"
)

// +kubebuilder:object:root=true

// DrainPolicyList is a list of DrainPolicies.
type DrainPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []DrainPolicy `json:"items"`
}
