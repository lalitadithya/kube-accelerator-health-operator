package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// AnnotationResetCircuitBreakers resets the tripped circuit breakers of a
// QuarantinePolicy. After the cause of a trip is fixed, set it to a new value,
// such as the current time: the core closes the breakers that tripped before
// it saw the value, records the value in status.lastHandledReset, and goes on
// with the Incidents that are still open. A reset lifts no quarantine.
const AnnotationResetCircuitBreakers = "accelerator-health.node.x-k8s.io/reset-circuit-breakers"

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Tripped",type=string,JSONPath=`.status.conditions[?(@.type=="CircuitBreakerTripped")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// QuarantinePolicy decides how the quarantine stage keeps a failed node from
// accepting new workloads, and limits how many nodes it quarantines. It holds
// the configuration of the fault-quarantine of NVSentinel.
//
// The rules of every QuarantinePolicy apply together, and so do their circuit
// breakers, so a policy can hold the rules of one team or of one kind of
// accelerator. The quarantine lasts until the node returns to service. The
// core then removes the cordon, the taints and the labels that it applied, and
// keeps those that were there before.
//
// The quarantine controller reads the QuarantinePolicies once, when it starts,
// as the fault-quarantine of NVSentinel reads its configuration: a change of a
// policy takes effect when the controller starts again. The controller does
// not start when a rule does not compile.
type QuarantinePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the rules and the circuit breakers.
	// +optional
	Spec QuarantinePolicySpec `json:"spec,omitempty"`

	// Status is the state of the policy and of its circuit breakers.
	// +optional
	Status QuarantinePolicyStatus `json:"status,omitempty"`
}

// QuarantinePolicySpec is the rules and the circuit breakers of a
// QuarantinePolicy.
type QuarantinePolicySpec struct {
	// Rules decide the quarantine of a node. Every rule that matches applies:
	// the node gets the cordon, the taint and the label of each of them. A node
	// that no rule matches is not quarantined, and the pipeline does not go on
	// with its Incident.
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

// QuarantineRule quarantines the nodes that it matches.
// +kubebuilder:validation:XValidation:rule="(has(self.cordon) && self.cordon) || has(self.taint) || has(self.label)",message="set at least one of cordon, taint and label"
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind != 'Pod')) && (!has(self.match.any) || self.match.any.all(r, r.kind != 'Pod'))",message="match can use only Incident and Node rules"
type QuarantineRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority settles the conflicts between the rules that match a node: when
	// two of them set a taint with the same key and value, the rule with the
	// highest priority sets its effect, and when two of them set a label with
	// the same key, the rule with the highest priority sets its value. A later
	// failure of the node cannot lower the value of a label while the node is
	// quarantined. For equal priorities, the later rule wins, in the order of
	// the names of the policies and of their rules.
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
	// +kubebuilder:validation:XValidation:rule="self.effect == 'NoSchedule' || self.effect == 'PreferNoSchedule'",message="the effect must be NoSchedule or PreferNoSchedule: only the drain stage moves the pods of the node"
	// +kubebuilder:validation:XValidation:rule="!has(self.timeAdded)",message="timeAdded cannot be set"
	// +optional
	Taint *corev1.Taint `json:"taint,omitempty"`

	// Label is set on the node while it is quarantined, for example for the
	// workloads or the tools that select nodes by label.
	// +optional
	Label *QuarantineLabel `json:"label,omitempty"`
}

// QuarantineLabel is a label of a quarantined node.
type QuarantineLabel struct {
	// Key is the key of the label.
	// +kubebuilder:validation:MaxLength=317
	// +kubebuilder:validation:Pattern=`^([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*/)?[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$`
	// +required
	Key string `json:"key"`

	// Value is the value of the label.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^(([A-Za-z0-9][-A-Za-z0-9_.]*)?[A-Za-z0-9])?$`
	// +optional
	Value string `json:"value,omitempty"`
}

// CircuitBreaker stops the quarantines when too many nodes fail at once,
// which is more likely a fault of the cluster or of a health check than of
// the nodes. It counts the quarantines of the nodes that it guards, whichever
// rule applied them, and trips when one of its limits is reached. While it is
// tripped, the core does not quarantine the nodes that it guards, and does not
// end their quarantines either, until an operator resets it with
// AnnotationResetCircuitBreakers.
//
// To bound both a share of the nodes and a number of nodes, such as 5% but
// never more than 10 nodes, use two breakers with the same match: the lower
// limit binds.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind == 'Node')) && (!has(self.match.any) || self.match.any.all(r, r.kind == 'Node'))",message="match can use only Node rules"
// +kubebuilder:validation:XValidation:rule="has(self.maxQuarantinedInWindow) || has(self.maxQuarantined)",message="set at least one of maxQuarantinedInWindow and maxQuarantined"
type CircuitBreaker struct {
	// Name identifies the breaker in the status, the events and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Match selects the nodes that the breaker guards, such as the nodes with
	// accelerators. The percentages of the limits are of these nodes. It can
	// read only the Node.
	// +required
	Match Match `json:"match"`

	// Window is the sliding window of MaxQuarantinedInWindow, from 1s to 24h.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1s') && duration(self) <= duration('24h')",message="must be from 1s to 24h"
	// +kubebuilder:default="5m"
	// +optional
	Window *metav1.Duration `json:"window,omitempty"`

	// MaxQuarantinedInWindow limits the rate of the quarantines: the breaker
	// trips when the core has quarantined this many of the nodes that it
	// guards within the window. It is a number of nodes, or a percentage of the
	// nodes that the breaker guards, rounded up. A rate under the limit can
	// still quarantine every node over time: MaxQuarantined bounds the total.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 1 : self.matches('^(100|[1-9][0-9]?)%$')",message="must be a number of nodes from 1, or a percentage from 1% to 100%"
	// +optional
	MaxQuarantinedInWindow *intstr.IntOrString `json:"maxQuarantinedInWindow,omitempty"`

	// MaxQuarantined limits the total: the breaker trips when the core holds
	// this many of the nodes that it guards quarantined at the same time,
	// whenever it quarantined them. It counts only the quarantines of the core,
	// not the cordons of others. It is a number of nodes, or a percentage of
	// the nodes that the breaker guards, rounded up.
	// +kubebuilder:validation:XIntOrString
	// +kubebuilder:validation:MaxLength=4
	// +kubebuilder:validation:XValidation:rule="type(self) == int ? self >= 1 : self.matches('^(100|[1-9][0-9]?)%$')",message="must be a number of nodes from 1, or a percentage from 1% to 100%"
	// +optional
	MaxQuarantined *intstr.IntOrString `json:"maxQuarantined,omitempty"`
}

// CircuitBreakerState is the state of a circuit breaker.
// +kubebuilder:validation:Enum=Closed;Tripped
type CircuitBreakerState string

const (
	// CircuitBreakerClosed lets the core quarantine the nodes.
	CircuitBreakerClosed CircuitBreakerState = "Closed"
	// CircuitBreakerTripped stops the quarantines until an operator resets the
	// breaker.
	CircuitBreakerTripped CircuitBreakerState = "Tripped"
)

// QuarantinePolicyStatus is the state of a QuarantinePolicy and of its
// circuit breakers.
type QuarantinePolicyStatus struct {
	// Conditions report the state of the policy: CircuitBreakerTripped, which
	// is True while one of its breakers is tripped.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// CircuitBreakers is the state of each circuit breaker.
	// +listType=map
	// +listMapKey=name
	// +optional
	CircuitBreakers []CircuitBreakerStatus `json:"circuitBreakers,omitempty"`

	// LastHandledReset is the last value of AnnotationResetCircuitBreakers
	// that the core handled.
	// +optional
	LastHandledReset string `json:"lastHandledReset,omitempty"`
}

// CircuitBreakerStatus is the state of one circuit breaker.
type CircuitBreakerStatus struct {
	// Name is the name of the breaker.
	// +required
	Name string `json:"name"`

	// State is Closed or Tripped.
	// +required
	State CircuitBreakerState `json:"state"`

	// LastTransitionTime is when the state last changed.
	// +optional
	LastTransitionTime metav1.Time `json:"lastTransitionTime,omitempty"`

	// Nodes is the number of nodes that the breaker guards.
	// +optional
	Nodes int32 `json:"nodes,omitempty"`

	// Quarantined is the number of these nodes that the core holds
	// quarantined.
	// +optional
	Quarantined int32 `json:"quarantined,omitempty"`

	// QuarantinedInWindow is the number of these nodes that the core
	// quarantined within the window.
	// +optional
	QuarantinedInWindow int32 `json:"quarantinedInWindow,omitempty"`
}

// +kubebuilder:object:root=true

// QuarantinePolicyList is a list of QuarantinePolicies.
type QuarantinePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []QuarantinePolicy `json:"items"`
}
