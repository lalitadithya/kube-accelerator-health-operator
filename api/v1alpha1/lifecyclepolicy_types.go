package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// LifecycleTrigger is when a rule of a LifecyclePolicy runs its tests.
// +kubebuilder:validation:Enum=Periodic;NewNode;Preflight;Postflight
type LifecycleTrigger string

const (
	// LifecycleTriggerPeriodic runs the tests on the idle nodes that the rule matches, at the interval of the rule.
	LifecycleTriggerPeriodic LifecycleTrigger = "Periodic"
	// LifecycleTriggerNewNode runs the tests on the new nodes that the rule matches, before they accept workloads.
	LifecycleTriggerNewNode LifecycleTrigger = "NewNode"
	// LifecycleTriggerPreflight runs the tests in the pods of a workload that the rule matches, before it starts.
	LifecycleTriggerPreflight LifecycleTrigger = "Preflight"
	// LifecycleTriggerPostflight runs the tests on the hardware of a failed workload, after the workload releases it.
	LifecycleTriggerPostflight LifecycleTrigger = "Postflight"
)

// The names of the preflight webhook in the pods and the namespaces of the workloads, which the checks read.
const (
	// PreflightAddressVariable is the variable of each check with the address of the incident gRPC API, as host:port.
	// NVSentinel: preflight/pkg/webhook/injector.go: Injector.injectHealthPublishEnv
	PreflightAddressVariable = "INCIDENT_SERVICE_ADDRESS"
	// PreflightVolumeName is the projected volume of the pod token and of the CA copy in each pod with checks.
	// NVSentinel: preflight/pkg/webhook/injector.go: connectorTokenVolumeName
	PreflightVolumeName = "accelerator-health-incident-service"
	// PreflightVolumePath is the path of PreflightVolumeName in each check, with the files token and ca.crt.
	PreflightVolumePath = "/var/run/incident-service"
	// PreflightCAConfigMap is the copy of the CA bundle of the apiserver in each namespace of a pod with checks.
	// NVSentinel: preflight/pkg/webhook/injector.go: HealthPublishCAConfigMapName
	PreflightCAConfigMap = "accelerator-health-apiserver-ca"
	// PreflightLabel is the label of the ConfigMaps of the preflight webhook, with the value "true".
	// NVSentinel: preflight/pkg/controller/ca_configmap.go: caBundleLabel
	PreflightLabel = "accelerator-health.node.x-k8s.io/preflight"
	// PreflightCAHashAnnotation is the annotation of a CA copy with the SHA-256 hash of its CA bundle, in hexadecimal.
	PreflightCAHashAnnotation = "accelerator-health.node.x-k8s.io/ca-sha256"
)

// The records of the preflight webhook on a pod of a gang, which the preflight controller reads.
const (
	// PreflightRuleAnnotation is the annotation of a gang pod with the Preflight rule of its checks, as policy/rule.
	PreflightRuleAnnotation = "accelerator-health.node.x-k8s.io/preflight-rule"
	// PreflightPodGroupAnnotation is the annotation of a gang pod with the name of the PodGroup of its gang.
	PreflightPodGroupAnnotation = "accelerator-health.node.x-k8s.io/preflight-pod-group"
	// PreflightChecksAnnotation is the annotation of a gang pod with the names of its checks, in order, with commas.
	PreflightChecksAnnotation = "accelerator-health.node.x-k8s.io/preflight-checks"
)

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// LifecyclePolicy is the rules that validate nodes outside of an incident.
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
	// Rules are the rules that run tests outside of an incident.
	// +kubebuilder:validation:MaxItems=64
	// +listType=map
	// +listMapKey=name
	// +optional
	Rules []LifecycleRule `json:"rules,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: NewNodeValidationConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ValidationConfigurationSpec

// LifecycleRule runs tests on the nodes or the pods that it matches, at its trigger.
// +kubebuilder:validation:XValidation:rule="(!has(self.match.all) || self.match.all.all(r, r.kind == (self.trigger in ['Periodic', 'NewNode'] ? 'Node' : 'Pod'))) && (!has(self.match.any) || self.match.any.all(r, r.kind == (self.trigger in ['Periodic', 'NewNode'] ? 'Node' : 'Pod')))",message="the rules of Periodic and NewNode match nodes with Node rules, and the rules of Preflight and Postflight match pods with Pod rules"
// +kubebuilder:validation:XValidation:rule="has(self.interval) == (self.trigger == 'Periodic')",message="set interval with the trigger Periodic, and only with it"
// +kubebuilder:validation:XValidation:rule="!has(self.batchPeriod) || self.trigger == 'NewNode'",message="batchPeriod applies only to the trigger NewNode"
// +kubebuilder:validation:XValidation:rule="(!has(self.readinessCriteria) && !has(self.groupBy)) || self.trigger in ['Periodic', 'NewNode']",message="readinessCriteria and groupBy apply only to the triggers Periodic and NewNode"
// +kubebuilder:validation:XValidation:rule="!has(self.gangDiscovery) || self.trigger in ['Preflight', 'Postflight']",message="gangDiscovery applies only to the triggers Preflight and Postflight"
// +kubebuilder:validation:XValidation:rule="!has(self.schedulingGate) || self.trigger == 'NewNode'",message="schedulingGate applies only to the trigger NewNode"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type LifecycleRule struct {
	// Name identifies the rule in the events, the logs and the metrics.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Priority is the priority of the rule: of the rules of a trigger that match, the highest priority wins.
	// +optional
	Priority int32 `json:"priority,omitempty"`

	// Match selects the nodes or the pods of the rule.
	// +required
	Match Match `json:"match"`

	// Trigger is when the rule runs its tests.
	// +required
	Trigger LifecycleTrigger `json:"trigger"`

	// Tests are the ValidationTests that the rule runs.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +required
	Tests []ValidationTestReference `json:"tests"`

	// ReadinessCriteria are the criteria that a node must meet before a test starts on it.
	// +kubebuilder:validation:MaxItems=16
	// +listType=map
	// +listMapKey=name
	// +optional
	ReadinessCriteria []ReadinessCriterion `json:"readinessCriteria,omitempty"`

	// GroupBy is a node label key that groups the nodes, such as the nodes of a rack.
	// +kubebuilder:validation:MaxLength=317
	// +optional
	GroupBy string `json:"groupBy,omitempty"`

	// Interval is the time between two runs of the tests on a node or a group.
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1h')",message="must be at least 1h"
	// +optional
	Interval *metav1.Duration `json:"interval,omitempty"`

	// BatchPeriod is how long the core collects new nodes into one ValidationRequest.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s') && duration(self) <= duration('1h')",message="must be more than 0s and at most 1h"
	// +optional
	BatchPeriod *metav1.Duration `json:"batchPeriod,omitempty"`

	// SchedulingGate is the gate that keeps workloads off the new nodes until their tests pass.
	// +optional
	SchedulingGate *SchedulingGate `json:"schedulingGate,omitempty"`

	// GangDiscovery is how the core finds the gang of a pod that the rule matches.
	// +optional
	GangDiscovery *GangDiscovery `json:"gangDiscovery,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: SchedulingGateConfig

// SchedulingGate is the gate of the new nodes: a cordon, taints, or both.
// +kubebuilder:validation:XValidation:rule="(has(self.cordon) && self.cordon) || has(self.taints)",message="set cordon, taints, or both"
//
//nolint:lll // kubebuilder marker must stay on one line
type SchedulingGate struct {
	// Cordon is true when the gate cordons the nodes.
	// +optional
	Cordon bool `json:"cordon,omitempty"`

	// Taints are the taints of the gate.
	// +kubebuilder:validation:MaxItems=16
	// +listType=atomic
	// +optional
	Taints []GateTaint `json:"taints,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TaintConfig

// GateTaint is a taint of the gate of the new nodes.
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

	// Effect is the effect of the taint.
	// +kubebuilder:validation:Enum=NoSchedule;PreferNoSchedule;NoExecute
	// +required
	Effect corev1.TaintEffect `json:"effect"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: CriteriaSpec

// ReadinessCriterion is a named CEL expression that a node must meet before a test starts on it.
type ReadinessCriterion struct {
	// Name identifies the criterion in the logs and in the conditions.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +required
	Name string `json:"name"`

	// Expression is a CEL expression that returns a bool, and reads the variables `node` and `resourceSlices`.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=4096
	// +required
	Expression string `json:"expression"`
}

// GangDiscoveryType is the scheduler that forms the gangs of the workloads.
// +kubebuilder:validation:Enum=Kubernetes;PodGroup
type GangDiscoveryType string

const (
	// GangDiscoveryKubernetes is the gangs of native Kubernetes.
	GangDiscoveryKubernetes GangDiscoveryType = "Kubernetes"
	// GangDiscoveryPodGroup is a scheduler that keeps its gangs in a PodGroup custom resource, such as Volcano or KAI.
	GangDiscoveryPodGroup GangDiscoveryType = "PodGroup"
)

// NVSentinel: preflight/api/v1alpha1/preflightconfig_types.go: GangDiscoverySpec
// NVSentinel: preflight/pkg/config/config.go: GangCoordinationConfig

// GangDiscovery is the scheduler that forms the gangs of the workloads, and how long a test waits for its gang.
// +kubebuilder:validation:XValidation:rule="(self.type == 'PodGroup') == (has(self.name) && has(self.podGroupGVR) && has(self.minCountExpr))",message="a PodGroup scheduler needs name, podGroupGVR and minCountExpr, and native Kubernetes takes none of them"
// +kubebuilder:validation:XValidation:rule="(self.type == 'PodGroup') == (has(self.annotationKeys) || has(self.labelKeys))",message="a PodGroup scheduler needs annotationKeys or labelKeys, and native Kubernetes takes none of them"
// +kubebuilder:validation:XValidation:rule="self.type == 'PodGroup' || (!has(self.name) && !has(self.podGroupGVR) && !has(self.minCountExpr))",message="native Kubernetes takes no name, podGroupGVR or minCountExpr"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type GangDiscovery struct {
	// Type is the scheduler that forms the gangs: native Kubernetes, or a PodGroup scheduler.
	// +required
	Type GangDiscoveryType `json:"type"`

	// Timeout is how long the tests of a pod wait for the start of the other pods of its gang.
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="duration(self) >= duration('1m') && duration(self) <= duration('1h')",message="must be from 1m to 1h"
	// +required
	Timeout metav1.Duration `json:"timeout"`

	// Name is the name of the scheduler, such as volcano.
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:Pattern=`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`
	// +optional
	Name string `json:"name,omitempty"`

	// AnnotationKeys are the pod annotations that name the PodGroup of the pod, in order.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	AnnotationKeys []string `json:"annotationKeys,omitempty"`

	// LabelKeys are the pod labels that name the PodGroup of the pod.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	LabelKeys []string `json:"labelKeys,omitempty"`

	// PodGroupGVR is the resource of the PodGroups of the scheduler.
	// +optional
	PodGroupGVR *GroupVersionResource `json:"podGroupGVR,omitempty"`

	// MinCountExpr is a CEL expression on the variable `podGroup` that returns the smallest number of pods of the gang.
	// +kubebuilder:validation:MaxLength=1024
	// +optional
	MinCountExpr string `json:"minCountExpr,omitempty"`
}

// NVSentinel: preflight/api/v1alpha1/preflightconfig_types.go: GroupVersionResource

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

	// Items are the LifecyclePolicies.
	Items []LifecyclePolicy `json:"items"`
}
