package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PipelinePolicy decides what the stages of the pipeline do with the failures
// of a node: the quarantine, the drain, the remediation and the revalidation.
// It also limits how many nodes the quarantine stage quarantines.
//
// A rule has a section for each stage that it decides. For each stage, the
// rule with the highest priority that matches and that has the section of the
// stage decides. The `enabled` field of its section turns the stage on or off.
// A rule with no section of a stage lets the next rule decide for that stage.
// For equal priorities, the first rule wins, in the order of the policy names
// and of the rules in each policy.
//
// When no rule decides, or the section has `enabled: false`, the stage writes
// nothing. The pipeline then stops at that stage for the Incident, until a
// new report changes the Incident.
//
// The rules and the circuit breakers of all the PipelinePolicies apply
// together. Each controller reads the PipelinePolicies only when it starts. A
// change of a policy takes effect after a restart of the controllers. A
// controller does not start when a rule does not compile.
type PipelinePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules and the circuit breakers.
	// +optional
	Spec PipelinePolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy.
	// +optional
	Status PolicyStatus `json:"status,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: TomlConfig
// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig
// NVSentinel: fault-remediation/pkg/config/config.go: TomlConfig
// NVSentinel: fault-quarantine/pkg/config/config.go: ValidationConfig

// PipelinePolicySpec is the rules and the circuit breakers of a
// PipelinePolicy.
type PipelinePolicySpec struct {
	// Rules decide the stages of the pipeline for the failures that they
	// match.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []PipelineRule `json:"rules,omitempty"`

	// CircuitBreakers limit how many nodes the quarantine stage quarantines.
	// Only the quarantine stage reads them.
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	// +optional
	CircuitBreakers []CircuitBreaker `json:"circuitBreakers,omitempty"`
}

// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet

// PipelineRule decides the stages of the pipeline for the failures that it
// matches. It has a section for each stage that it decides.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
// +kubebuilder:validation:XValidation:rule="has(self.quarantine) || has(self.drain) || has(self.remediation) || has(self.revalidation)",message="set at least one of quarantine, drain, remediation and revalidation"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type PipelineRule struct {
	// Name identifies the rule in the status, the events and the logs.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority orders the rules: for each stage, the rule with the highest
	// priority that matches and that has the section of the stage wins. It
	// also settles the conflicts between the labels of a quarantine.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the failures of the rule. It can read the Incident and the
	// Node. An Incident rule reads one open failure of the Incident. The rule
	// matches when it matches one of the open failures.
	// +required
	Match Match `json:"match"`

	// Quarantine decides how the quarantine stage keeps new workloads off the
	// node.
	// +optional
	Quarantine *QuarantineSection `json:"quarantine,omitempty"`

	// Drain decides how the workloads leave the quarantined node.
	// +optional
	Drain *DrainSection `json:"drain,omitempty"`

	// Remediation decides whether the core remediates the drained node.
	// +optional
	Remediation *RemediationSection `json:"remediation,omitempty"`

	// Revalidation decides the tests that the node passes before it returns
	// to service.
	// +optional
	Revalidation *RevalidationSection `json:"revalidation,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: QuarantineRuleSet

// QuarantineSection is the quarantine of the failures of a rule: the cordon,
// the taint and the label that the quarantine stage applies to the node. The
// quarantine lasts until the node returns to service. The core then removes
// the cordon, the taint and the label that it applied, and keeps those that
// were there before.
//
// While the quarantine holds, a later failure can make it grow: the stage
// adds the cordon, the taint and the label of the rule that decides then. The
// quarantine never shrinks before its release.
// +kubebuilder:validation:XValidation:rule="self.enabled == (has(self.cordon) || has(self.taint) || has(self.label))",message="an enabled quarantine sets at least one of cordon, taint and label, and a disabled quarantine sets none of them"
//
//nolint:lll // kubebuilder marker must stay on one line
type QuarantineSection struct {
	// Enabled is true when the stage quarantines the node. It is false when
	// the rule keeps the node out of the quarantine. The pipeline then stops
	// for the Incident.
	// +required
	Enabled bool `json:"enabled"`

	// Cordon marks the node unschedulable. It is an empty object: `cordon: {}`.
	// +optional
	Cordon *Cordon `json:"cordon,omitempty"`

	// Taint keeps the new pods that do not tolerate it off the node. Its
	// effect is NoSchedule or PreferNoSchedule, not NoExecute: only the drain
	// stage moves the pods of the node.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="self.effect == 'NoSchedule' || self.effect == 'PreferNoSchedule'",message="the effect must be NoSchedule or PreferNoSchedule: only the drain stage moves the pods of the node"
	// +kubebuilder:validation:XValidation:rule="!has(self.timeAdded)",message="timeAdded cannot be set"
	// +optional
	Taint *corev1.Taint `json:"taint,omitempty"`

	// Label is a label that the quarantine adds to the node, for the
	// workloads or the tools that select nodes by label. For two values of a
	// key, the rule with the highest priority sets the value. While the
	// quarantine holds, a later rule with a lower priority cannot replace the
	// value. For equal priorities, the later rule wins, in the order of the
	// policy names and of the rules in each policy.
	// +optional
	Label *QuarantineLabel `json:"label,omitempty"`
}

// Cordon marks a node unschedulable. It has no fields.
type Cordon struct{}

// NVSentinel: fault-quarantine/pkg/config/config.go: Label

// QuarantineLabel is a label of a quarantined node.
type QuarantineLabel struct {
	// Key is the key of the label.
	// +kubebuilder:validation:MaxLength=317
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`
	// +required
	Key string `json:"key"`

	// Value is the value of the label.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`
	// +optional
	Value string `json:"value,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/rule_sets.go: DrainRuleSet

// DrainSection is the drain of the failures of a rule: how the workloads
// leave the quarantined node before the core remediates it. The drain stage
// decides the drain once, with the open failures when the drain starts. The
// decision holds until the drain ends. A later failure can widen a partial
// drain to more devices or to the whole node, with the pod policies of the
// same rule.
//
// The core never moves the pods of DaemonSets or mirror pods. It does not
// wait for a pod that is not ready for more than 5 minutes. For a recovery at
// the scope of a device, the drain moves only the pods that use the device.
// +kubebuilder:validation:XValidation:rule="self.enabled ? has(self.policies) : !has(self.policies) && !has(self.onlyPodRequestingDevices)",message="an enabled drain sets policies, and a disabled drain sets no other field"
//
//nolint:lll // kubebuilder marker must stay on one line
type DrainSection struct {
	// Enabled is true when the stage drains the node. It is false when the
	// rule stops the pipeline at the drain. The core then does not remediate
	// the node, and the node stays quarantined.
	// +required
	Enabled bool `json:"enabled"`

	// Policies decide how each pod leaves the node: the first pod policy that
	// selects the pod decides. A pod that no pod policy selects stays on the
	// node, and the drain does not wait for it.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	Policies []PodPolicy `json:"policies,omitempty"`

	// OnlyPodRequestingDevices is true when a drain of the whole node moves
	// only the pods that use an accelerator device of the node. The devices
	// are of the kinds that the knowledge plugins declare. The other pods,
	// such as the infrastructure services, stay on the node. When it is
	// false, the drain moves the pods that the pod policies select. The core
	// does not support true yet: the drain controller does not start with it.
	// +optional
	OnlyPodRequestingDevices bool `json:"onlyPodRequestingDevices,omitempty"`
}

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

// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet

// RemediationSection is the remediation of the failures of a rule. The core
// remediates with the recovery ladder of the Incident, one request at a time
// for an entity. It runs only the first step of the ladder yet: a refusal or
// a failure of the RemediationRequest ends the remediation.
// +kubebuilder:validation:XValidation:rule="self.enabled || !has(self.parameters)",message="a disabled remediation sets no other field"
//
//nolint:lll // kubebuilder marker must stay on one line
type RemediationSection struct {
	// Enabled is true when the stage remediates the node. It is false when
	// the rule stops the pipeline at the remediation, for example to keep a
	// node for an investigation. The core then creates no RemediationRequest.
	// The node stays quarantined until a new report changes the Incident, or
	// until someone deletes the Incident.
	// +required
	Enabled bool `json:"enabled"`

	// Parameters go to the remediation plugin with no change, in the
	// RemediationRequest.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: ValidationRuleSet

// RevalidationSection is the validation of the node after its failures are
// resolved. After a remediation that succeeded, the rule that matches all the
// failures of the spec, the resolved ones too, decides. The stage runs the
// tests in one ValidationRequest with the trigger Revalidation, and the node
// returns to service only when it passes the tests. An enabled section with
// no test passes the node at once. A section with `enabled: false` stops the
// pipeline: the node stays quarantined.
// +kubebuilder:validation:XValidation:rule="self.enabled || !has(self.tests)",message="a disabled revalidation names no test"
//
//nolint:lll // kubebuilder marker must stay on one line
type RevalidationSection struct {
	// Enabled is true when the stage validates the node. It is false when the
	// rule stops the pipeline at the validation: the node is not released.
	// +required
	Enabled bool `json:"enabled"`

	// Tests are the ValidationTests that the node passes before it returns to
	// service.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Tests []ValidationTestReference `json:"tests,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: CircuitBreaker

// CircuitBreaker stops the quarantines when too many nodes fail at the same
// time. Such a failure is more likely a fault of the cluster or of a health
// check than of the nodes. It counts the quarantines of all the nodes of the
// cluster, from all the rules. It trips when the count reaches one of its
// limits. After it trips, the core does not start or end quarantines until a
// cluster admin resets it.
//
// The state of the breaker is in the ConfigMap
// `circuit-breaker-<policy>-<name>`, in the namespace of the quarantine
// controller. Its key `status` is CLOSED or TRIPPED. To reset the breaker, set
// `status` to CLOSED and restart the quarantine controller. The key `cursor`
// must be RESUME, because the core does not support the cursor CREATE of
// fault-quarantine.
//
// To limit both a percentage and a number of nodes, such as 5% but not more
// than 10 nodes, use two breakers. The lower limit applies.
// +kubebuilder:validation:XValidation:rule="!has(self.match) || ((!has(self.match.all) || self.match.all.all(r, r.kind == 'Node')) && (!has(self.match.any) || self.match.any.all(r, r.kind == 'Node')))",message="match can use only Node rules"
// +kubebuilder:validation:XValidation:rule="has(self.maxQuarantinedInWindow) || has(self.maxQuarantined)",message="set at least one of maxQuarantinedInWindow and maxQuarantined"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type CircuitBreaker struct {
	// Name identifies the breaker in the status, the events and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Match selects the nodes that the breaker guards, such as the nodes of a
	// pool. It can read only the Node. The core does not support it yet: the
	// quarantine controller does not start when a breaker has a match.
	// +optional
	Match *Match `json:"match,omitempty"`

	// Window is the period before now in which `maxQuarantinedInWindow`
	// counts the quarantines, from 1s to 24h. The default is 5m.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('24h')",message="must be from 1s to 24h"
	// +kubebuilder:default="5m"
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// MaxQuarantinedInWindow limits the rate of the quarantines. The breaker
	// trips when the core quarantined this many of its nodes in the window.
	// It is a number of nodes, or a percentage of the nodes of the breaker,
	// rounded up. The core checks the breaker before each quarantine and each
	// release, so the breaker trips at the first check after the count
	// reaches the limit. A rate under the limit can still quarantine all the
	// nodes over time: `maxQuarantined` limits the total.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 1 : self.matches('^(100|[1-9][0-9]?)%$')",message="must be a number of nodes from 1, or a percentage from 1% to 100%"
	// +optional
	MaxQuarantinedInWindow *intstr.IntOrString `json:"maxQuarantinedInWindow,omitempty"`

	// MaxQuarantined limits the total. The breaker trips when the core holds
	// this many of its nodes in quarantine at the same time, with no time
	// window. It counts only the quarantines of the core, not the cordons of
	// others. It is a number of nodes, or a percentage of the nodes of the
	// breaker, rounded up.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 1 : self.matches('^(100|[1-9][0-9]?)%$')",message="must be a number of nodes from 1, or a percentage from 1% to 100%"
	// +optional
	MaxQuarantined *intstr.IntOrString `json:"maxQuarantined,omitempty"`
}

// +kubebuilder:object:root=true

// PipelinePolicyList is a list of PipelinePolicies.
type PipelinePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []PipelinePolicy `json:"items"`
}
