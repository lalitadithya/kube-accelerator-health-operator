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

// QuarantinePolicy decides how the quarantine stage keeps new workloads off a
// failed node. It also limits how many nodes the stage quarantines.
//
// The rules and the circuit breakers of all the QuarantinePolicies apply
// together. This lets a policy hold the rules of one team, or of one kind of
// accelerator. The quarantine lasts until the node returns to service. The
// core then removes the cordon, the taints and the labels that it applied, and
// keeps those that were there before.
//
// The quarantine controller reads the QuarantinePolicies only when it starts.
// A change of a policy takes effect after a restart of the controller. The
// controller does not start when a rule does not compile.
type QuarantinePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules and the circuit breakers.
	// +optional
	Spec QuarantinePolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy.
	// +optional
	Status PolicyStatus `json:"status,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: TomlConfig

// QuarantinePolicySpec is the rules and the circuit breakers of a
// QuarantinePolicy.
type QuarantinePolicySpec struct {
	// Rules decide the quarantine of a node. All the rules that match apply:
	// the node gets the cordon, the taint and the label of each rule. When no
	// rule matches, the node gets no quarantine, and the pipeline stops for
	// its Incident.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []QuarantineRule `json:"rules,omitempty"`

	// CircuitBreakers limit how many nodes the core quarantines.
	// +kubebuilder:validation:MaxItems=8
	// +listType=map
	// +listMapKey=name
	// +optional
	CircuitBreakers []CircuitBreaker `json:"circuitBreakers,omitempty"`
}

// NVSentinel: fault-quarantine/pkg/config/config.go: QuarantineRuleSet

// QuarantineRule quarantines the nodes that it matches.
// +kubebuilder:validation:XValidation:rule="(has(self.cordon) && self.cordon) || has(self.taint) || has(self.label)",message="set at least one of cordon, taint and label"
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type QuarantineRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority settles the conflicts between the rules that match a node. For
	// two taints with the same key and value, the rule with the highest
	// priority sets the effect. For two labels with the same key, the rule
	// with the highest priority sets the value. While the quarantine holds,
	// the rule of a later failure cannot replace a label value with a lower
	// priority. For equal priorities, the later rule wins, in the order of the
	// policy names and of the rules in each policy.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the failures that the rule quarantines. It can read the
	// Incident and the Node.
	// +required
	Match Match `json:"match"`

	// Cordon is true to mark the node unschedulable.
	// +optional
	Cordon bool `json:"cordon,omitempty"`

	// Taint keeps the new pods that do not tolerate it off the node. Its
	// effect is NoSchedule or PreferNoSchedule, not NoExecute: only the drain
	// stage moves the pods of the node.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="self.effect == 'NoSchedule' || self.effect == 'PreferNoSchedule'",message="the effect must be NoSchedule or PreferNoSchedule: only the drain stage moves the pods of the node"
	// +kubebuilder:validation:XValidation:rule="!has(self.timeAdded)",message="timeAdded cannot be set"
	// +optional
	Taint *corev1.Taint `json:"taint,omitempty"`

	// Label is a label that the quarantine adds to the node, for the
	// workloads or the tools that select nodes by label.
	// +optional
	Label *QuarantineLabel `json:"label,omitempty"`
}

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

// QuarantinePolicyList is a list of QuarantinePolicies.
type QuarantinePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []QuarantinePolicy `json:"items"`
}
