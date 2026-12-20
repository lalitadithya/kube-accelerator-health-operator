package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicy

// BatchFailurePolicy is what the core does with a test that cannot get the minimum number of nodes of a batch.
// +kubebuilder:validation:Enum=Fail;Ignore
type BatchFailurePolicy string

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicyFail
const (
	// BatchFailurePolicyFail fails the ValidationRequest.
	BatchFailurePolicyFail BatchFailurePolicy = "Fail"
	// BatchFailurePolicyIgnore skips the test, and records it in `status.skipped` of the ValidationRequest.
	BatchFailurePolicyIgnore BatchFailurePolicy = "Ignore"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Plugin",type=string,JSONPath=`.spec.plugin`
// +kubebuilder:printcolumn:name="Template",type=string,JSONPath=`.spec.template.kind`
// +kubebuilder:printcolumn:name="Batching",type=boolean,JSONPath=`.spec.supportsBatchingNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ValidationTest is an active test: a workload that checks the health of the accelerators of a node or a node group.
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
// +kubebuilder:validation:XValidation:rule="has(self.template) || has(self.plugin)",message="set template, plugin, or both"
// +kubebuilder:validation:XValidation:rule="!has(self.template) || !((self.template.apiVersion == 'batch/v1' && self.template.kind == 'Job') || (self.template.apiVersion == 'v1' && self.template.kind == 'Pod')) || !(has(self.nodesPath) || has(self.successCondition) || has(self.failureCondition))",message="a Job or a Pod takes no nodesPath, successCondition or failureCondition"
// +kubebuilder:validation:XValidation:rule="has(self.template) || (!has(self.nodesPath) && !has(self.successCondition) && !has(self.failureCondition))",message="nodesPath, successCondition and failureCondition need a template"
// +kubebuilder:validation:XValidation:rule="!has(self.template) || (has(self.nodesPath) && has(self.successCondition) && has(self.failureCondition)) || ((self.template.apiVersion == 'batch/v1' && self.template.kind == 'Job') || (self.template.apiVersion == 'v1' && self.template.kind == 'Pod'))",message="the template of a test runner needs nodesPath, successCondition and failureCondition"
// +kubebuilder:validation:XValidation:rule="(has(self.supportsBatchingNodes) && self.supportsBatchingNodes) || !has(self.minimumNodesPerBatch) || self.minimumNodesPerBatch == 1",message="minimumNodesPerBatch must be 1 when supportsBatchingNodes is false"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type ValidationTestSpec struct {
	// Plugin is the name of the KnowledgePlugin object of a plugin that is not Kubernetes native.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// Template is the resource of each run of the test: a batch/v1 Job, a v1 Pod, or the custom resource of a runner.
	// +kubebuilder:validation:EmbeddedResource
	// +kubebuilder:pruning:PreserveUnknownFields
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="has(self.apiVersion) && has(self.kind)",message="the template needs apiVersion and kind"
	// +optional
	Template *runtime.RawExtension `json:"template,omitempty"`

	// NodesPath is the list field of the custom resource of a test runner that gets the nodes of the run.
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^spec(\.[A-Za-z0-9_]+)+$`
	// +optional
	NodesPath string `json:"nodesPath,omitempty"`

	// SuccessCondition is the condition of the custom resource of a test runner that tells that the run passed.
	// +optional
	SuccessCondition *ConditionMatch `json:"successCondition,omitempty"`

	// FailureCondition is the condition of the custom resource of a test runner that tells that the run failed.
	// +optional
	FailureCondition *ConditionMatch `json:"failureCondition,omitempty"`

	// PassIf is a CEL expression that the result of a run must match for the test to pass.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	PassIf string `json:"passIf,omitempty"`

	// SupportsBatchingNodes is true when one run of the test can test more than one node.
	// +optional
	SupportsBatchingNodes bool `json:"supportsBatchingNodes,omitempty"`

	// MinimumNodesPerBatch is the smallest number of nodes in one run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	// +optional
	MinimumNodesPerBatch int32 `json:"minimumNodesPerBatch,omitempty"`

	// BatchFailurePolicy is what the core does when the targets cannot give the minimum number of nodes of a batch.
	// +kubebuilder:default=Fail
	// +optional
	BatchFailurePolicy BatchFailurePolicy `json:"batchFailurePolicy,omitempty"`

	// Timeout is the longest time of one attempt of a run.
	// +kubebuilder:default="30m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Retries is how many times the core runs a failed attempt again before the run fails.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +optional
	Retries int32 `json:"retries,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ConditionMatch

// ConditionMatch is a condition of a resource, with the status that it must have.
type ConditionMatch struct {
	// Type is the type of the condition, such as Succeeded.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=316
	// +required
	Type string `json:"type"`

	// Status is the status that the condition must have: True, False or Unknown.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`
}

// +kubebuilder:object:root=true

// ValidationTestList is a list of ValidationTests.
type ValidationTestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the ValidationTests.
	Items []ValidationTest `json:"items"`
}
