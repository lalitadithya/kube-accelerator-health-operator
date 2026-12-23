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

// PipelinePolicy is the rules of the stages of the pipeline for the failures of a node, and the circuit breakers.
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

// PipelinePolicySpec is the rules and the circuit breakers of a PipelinePolicy.
type PipelinePolicySpec struct {
	// Rules are the rules of the stages of the pipeline.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []PipelineRule `json:"rules,omitempty"`

	// CircuitBreakers are the limits of the number of nodes that the quarantine stage quarantines.
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	// +optional
	CircuitBreakers []CircuitBreaker `json:"circuitBreakers,omitempty"`
}

// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet

// PipelineRule is a rule of the stages of the pipeline: a match, and a section for each stage that it decides.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
// +kubebuilder:validation:XValidation:rule="has(self.quarantine) || has(self.drain) || has(self.logCollection) || has(self.remediation) || has(self.revalidation)",message="set at least one of quarantine, drain, logCollection, remediation and revalidation"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type PipelineRule struct {
	// Name identifies the rule in the status, the events and the logs.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority is the priority of the rule: of the rules that match, the rule with the highest priority wins.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match is the condition of the rule on one failure of the Incident and on the Node.
	// +required
	Match Match `json:"match"`

	// Quarantine is the quarantine section: how the quarantine stage keeps new workloads off the node.
	// +optional
	Quarantine *QuarantineSection `json:"quarantine,omitempty"`

	// Drain is the drain section: how the workloads leave the quarantined node.
	// +optional
	Drain *DrainSection `json:"drain,omitempty"`

	// LogCollection is the log collection section: whether the core collects the logs of the drained node.
	// +optional
	LogCollection *LogCollectionSection `json:"logCollection,omitempty"`

	// Remediation is the remediation section: whether the core remediates the drained node.
	// +optional
	Remediation *RemediationSection `json:"remediation,omitempty"`

	// Revalidation is the revalidation section: the tests that the node passes before it returns to service.
	// +optional
	Revalidation *RevalidationSection `json:"revalidation,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: QuarantineRuleSet

// QuarantineSection is the quarantine of the failures of a rule: the cordon, the taint and the label of the node.
// +kubebuilder:validation:XValidation:rule="self.enabled == (has(self.cordon) || has(self.taint) || has(self.label))",message="an enabled quarantine sets at least one of cordon, taint and label, and a disabled quarantine sets none of them"
//
//nolint:lll // kubebuilder marker must stay on one line
type QuarantineSection struct {
	// Enabled is true when the stage quarantines the node, and false when the rule keeps the node out of quarantine.
	// +required
	Enabled bool `json:"enabled"`

	// Cordon marks the node unschedulable: an empty object, `cordon: {}`.
	// +optional
	Cordon *Cordon `json:"cordon,omitempty"`

	// Taint is the taint of the quarantine, with the effect NoSchedule or PreferNoSchedule.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="self.effect == 'NoSchedule' || self.effect == 'PreferNoSchedule'",message="the effect must be NoSchedule or PreferNoSchedule: only the drain stage moves the pods of the node"
	// +kubebuilder:validation:XValidation:rule="!has(self.timeAdded)",message="timeAdded cannot be set"
	// +optional
	Taint *corev1.Taint `json:"taint,omitempty"`

	// Label is the label of the quarantine, for the workloads or the tools that select nodes by label.
	// +optional
	Label *QuarantineLabel `json:"label,omitempty"`
}

// Cordon marks a node unschedulable, and has no fields.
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

// DrainSection is the drain of the failures of a rule: how the workloads leave the quarantined node.
// +kubebuilder:validation:XValidation:rule="self.enabled ? has(self.policies) : !has(self.policies)",message="an enabled drain sets policies, and a disabled drain sets no other field"
//
//nolint:lll // kubebuilder marker must stay on one line
type DrainSection struct {
	// Enabled is true when the stage drains the node, and false when the rule stops the pipeline at the drain.
	// +required
	Enabled bool `json:"enabled"`

	// Policies are the pod policies of the drain, in order.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=32
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="self.all(p, p.mode == 'DeleteAfterTimeout' ? has(p.timeout) : !has(p.timeout))",message="set timeout with the mode DeleteAfterTimeout, and only with it"
	// +kubebuilder:validation:XValidation:rule="self.all(p, !has(p.timeout) || duration(p.timeout) >= duration('1m'))",message="a timeout must be at least 1m"
	// +listType=atomic
	// +optional
	Policies []PodPolicy `json:"policies,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/pod_policies.go: PodDrainPolicy

// PodPolicy is how the pods that match all of its selectors leave the node.
type PodPolicy struct {
	// Namespaces are glob patterns of the namespaces of the pods, such as `training-*`.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	Namespaces []string `json:"namespaces,omitempty"`

	// PodSelector selects the pods by their labels.
	// +optional
	PodSelector *metav1.LabelSelector `json:"podSelector,omitempty"`

	// OwnerKinds are the kinds of the controller of the pod in its owner reference, such as StatefulSet or Job.
	// +kubebuilder:validation:MaxItems=16
	// +kubebuilder:validation:items:MinLength=1
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	OwnerKinds []string `json:"ownerKinds,omitempty"`

	// Mode is how the pods leave the node.
	// +required
	Mode DrainMode `json:"mode"`

	// Timeout is the time from the creation of the Incident until DeleteAfterTimeout deletes the pods that are left.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// OnlyPodRequestingDevices is true when a full drain moves only the pods of the policy that use a configured device.
	// +optional
	OnlyPodRequestingDevices bool `json:"onlyPodRequestingDevices,omitempty"`
}

// NVSentinel: node-drainer/pkg/config/config.go: EvictMode

// DrainMode is how pods leave a node.
// +kubebuilder:validation:Enum=Evict;EvictionRequest;WaitForCompletion;DeleteAfterTimeout;External;Skip
type DrainMode string

// NVSentinel: node-drainer/pkg/config/config.go: ModeImmediateEvict
const (
	// DrainModeEvict evicts the pods with the Eviction API, which respects PodDisruptionBudgets and grace periods.
	DrainModeEvict DrainMode = "Evict"
	// DrainModeEvictionRequest asks the controllers of the pods to move them with the EvictionRequest API.
	DrainModeEvictionRequest DrainMode = "EvictionRequest"
	// DrainModeWaitForCompletion waits, with no deadline, until the pods exit.
	DrainModeWaitForCompletion DrainMode = "WaitForCompletion"
	// DrainModeDeleteAfterTimeout waits until the pods exit, and deletes the pods that are left after the timeout.
	DrainModeDeleteAfterTimeout DrainMode = "DeleteAfterTimeout"
	// DrainModeExternal gives the pods to a drain plugin, such as the Slinky drainer for the nodes of a Slurm cluster.
	DrainModeExternal DrainMode = "External"
	// DrainModeSkip leaves the pods on the node, and the drain does not wait for them.
	DrainModeSkip DrainMode = "Skip"
)

// NVSentinel: fault-remediation/pkg/reconciler/reconciler.go: ReconcilerConfig

// LogCollectionSection is the log collection of the failures of a rule: a pod that collects the logs of the node.
type LogCollectionSection struct {
	// Enabled is true when the stage collects the logs of the node before its remediation.
	// +required
	Enabled bool `json:"enabled"`
}

// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet

// RemediationSection is the remediation of the failures of a rule.
// +kubebuilder:validation:XValidation:rule="self.enabled || !has(self.parameters)",message="a disabled remediation sets no other field"
//
//nolint:lll // kubebuilder marker must stay on one line
type RemediationSection struct {
	// Enabled is true when the stage remediates the node, and false when the pipeline stops at the remediation.
	// +required
	Enabled bool `json:"enabled"`

	// Parameters are the parameters of the RemediationRequest, for the remediation plugin.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Parameters map[string]string `json:"parameters,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: ValidationRuleSet

// RevalidationSection is the validation of the impacted entities after their remediation, when their failure resolved.
// +kubebuilder:validation:XValidation:rule="self.enabled || !has(self.tests)",message="a disabled revalidation names no test"
//
//nolint:lll // kubebuilder marker must stay on one line
type RevalidationSection struct {
	// Enabled is true when the remediation stage validates the entities, and false when they pass with no validation.
	// +required
	Enabled bool `json:"enabled"`

	// Tests are the ValidationTests that each remediated entity passes before the node returns to service.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	Tests []ValidationTestReference `json:"tests,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: CircuitBreaker

// CircuitBreaker stops the quarantines when too many nodes fail at the same time.
// +kubebuilder:validation:XValidation:rule="!has(self.match) || ((!has(self.match.all) || self.match.all.all(r, r.kind == 'Node')) && (!has(self.match.any) || self.match.any.all(r, r.kind == 'Node')))",message="match can use only Node rules"
// +kubebuilder:validation:XValidation:rule="has(self.maxQuarantinedInWindow) || has(self.maxQuarantined)",message="set at least one of maxQuarantinedInWindow and maxQuarantined"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type CircuitBreaker struct {
	// Name identifies the breaker in the name of its ConfigMap, in the logs and in the metric labels.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Match selects the nodes that the breaker guards, such as the nodes of a pool, with Node rules.
	// +optional
	Match *Match `json:"match,omitempty"`

	// Window is the period before now in which `maxQuarantinedInWindow` counts the quarantines.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('24h')",message="must be from 1s to 24h"
	// +kubebuilder:default="5m"
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// MaxQuarantinedInWindow is the limit of the quarantines in the window: a number, or a percentage of the nodes.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 1 : self.matches('^(100|[1-9][0-9]?)%$')",message="must be a number of nodes from 1, or a percentage from 1% to 100%"
	// +optional
	MaxQuarantinedInWindow *intstr.IntOrString `json:"maxQuarantinedInWindow,omitempty"`

	// MaxQuarantined is the limit of the nodes in quarantine at the same time: a number, or a percentage of the nodes.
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

	// Items are the PipelinePolicies.
	Items []PipelinePolicy `json:"items"`
}
