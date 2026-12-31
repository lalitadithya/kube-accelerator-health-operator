package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// The label of the ClusterRoles whose rules the chart aggregates for the validation controller and the cache.
const (
	// AggregateToValidationLabel is the label of a ClusterRole of a test runner, with AggregateToValidationLabelValue.
	AggregateToValidationLabel = "accelerator-health.node.x-k8s.io/aggregate-to-validation"
	// AggregateToValidationLabelValue is the value of AggregateToValidationLabel.
	AggregateToValidationLabelValue = "true"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicy

// BatchFailurePolicy is what the core does with a test that cannot get the minimum number of nodes of a batch.
type BatchFailurePolicy string

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicyFail
const (
	// BatchFailurePolicyFail fails the ValidationRequest.
	BatchFailurePolicyFail BatchFailurePolicy = "Fail"
	// BatchFailurePolicyIgnore skips the test, and records it in `status.skipped` of the ValidationRequest.
	BatchFailurePolicyIgnore BatchFailurePolicy = "Ignore"
)

// +kubebuilder:object:root=true

// ValidationTest is an active test in a YAML file, and no custom resource: a workload that checks accelerators.
type ValidationTest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the test.
	// +required
	Spec ValidationTestSpec `json:"spec"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: TestConfig
// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ProviderConfig

// ValidationTestSpec is an active test.
type ValidationTestSpec struct {
	// Plugin is the name of the KnowledgePlugin object of a plugin that is not Kubernetes native.
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// Template is the resource of each run: a batch/v1 Job or the custom resource of a runner, or a preflight v1 Pod.
	// +optional
	Template *runtime.RawExtension `json:"template,omitempty"`

	// NodesPath is the list field of the custom resource of a test runner that gets the nodes of the run.
	// +optional
	NodesPath string `json:"nodesPath,omitempty"`

	// SuccessCondition is the condition of the Job or of the runner resource of a run that tells that the run passed.
	// +optional
	SuccessCondition *ConditionMatch `json:"successCondition,omitempty"`

	// FailureCondition is the condition of the Job or of the runner resource of a run that tells that the run failed.
	// +optional
	FailureCondition *ConditionMatch `json:"failureCondition,omitempty"`

	// PassIf is a CEL expression on the status of the Job or of the runner resource that a run must match to pass.
	// +optional
	PassIf string `json:"passIf,omitempty"`

	// SupportsBatchingNodes is true when one run of the test can test more than one node.
	// +optional
	SupportsBatchingNodes bool `json:"supportsBatchingNodes,omitempty"`

	// MinimumNodesPerBatch is the smallest number of nodes in one run.
	// +optional
	MinimumNodesPerBatch int32 `json:"minimumNodesPerBatch,omitempty"`

	// BatchFailurePolicy is what the core does when the targets cannot give the minimum number of nodes of a batch.
	// +optional
	BatchFailurePolicy BatchFailurePolicy `json:"batchFailurePolicy,omitempty"`

	// Timeout is the longest time of one attempt of a run.
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Retries is how many times the core runs a failed attempt again before the run fails.
	// +optional
	Retries int32 `json:"retries,omitempty"`

	// EnvPatterns are the glob patterns of the names of the workload variables that a preflight check copies.
	// +listType=atomic
	// +optional
	EnvPatterns []string `json:"envPatterns,omitempty"`

	// VolumeMountPatterns are the glob patterns of the names of the workload volume mounts that a preflight check copies.
	// +listType=atomic
	// +optional
	VolumeMountPatterns []string `json:"volumeMountPatterns,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ConditionMatch

// ConditionMatch is a condition of a resource, with the status that it must have.
type ConditionMatch struct {
	// Type is the type of the condition, such as Succeeded.
	// +required
	Type string `json:"type"`

	// Status is the status that the condition must have: True, False or Unknown.
	// +required
	Status metav1.ConditionStatus `json:"status"`
}
