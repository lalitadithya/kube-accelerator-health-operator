package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicy

// BatchFailurePolicy is what the core does with a test that cannot get the
// minimum number of nodes of a batch.
// +kubebuilder:validation:Enum=Fail;Ignore
type BatchFailurePolicy string

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: BatchFailurePolicyFail
const (
	// BatchFailurePolicyFail fails the ValidationRequest.
	BatchFailurePolicyFail BatchFailurePolicy = "Fail"
	// BatchFailurePolicyIgnore skips the test, and records it in
	// `status.skipped` of the ValidationRequest. A skipped test does not fail
	// the request.
	BatchFailurePolicyIgnore BatchFailurePolicy = "Ignore"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Plugin",type=string,JSONPath=`.spec.plugin`
// +kubebuilder:printcolumn:name="Template",type=string,JSONPath=`.spec.template.kind`
// +kubebuilder:printcolumn:name="Batching",type=boolean,JSONPath=`.spec.supportsBatchingNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ValidationTest registers an active test. An active test runs a workload on
// a node or a node group to check the health of its accelerators. A
// ValidationRequest or a LifecyclePolicy names the tests that it runs. A
// vendor or a cluster admin creates the ValidationTests.
//
// A test runs in one of three ways:
//
//   - The core runs the template, a Job or a Pod, on the target.
//   - A Kubernetes-native test runner runs the template: a custom resource,
//     such as the Certification of NVCRE. The core creates the resource with
//     the nodes of the run, and reads the outcome from its conditions.
//   - A plugin runs the test when the runner is not Kubernetes native. The
//     test names the plugin and has no template. A plugin can also prepare
//     the environment of a template, such as the interconnect domain of a
//     node group.
//
// It holds one test and its test provider, in place of entries of the
// ValidationConfiguration of NVSentinel.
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
	// Plugin is the name of the KnowledgePlugin object of a plugin that is
	// not Kubernetes native. Such a plugin has no controller, so the shim
	// calls it. With no template, the plugin runs the test, and writes its
	// outcome to the ValidationRequest. With a template, the plugin prepares
	// the environment of each run, and releases it after the run. A
	// Kubernetes-native test runner, such as NVCRE, needs no plugin.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// Template is the resource that the core creates for each run of the
	// test, in its own namespace, with its own name.
	//
	// The core runs a batch/v1 Job, or a v1 Pod for the tests before and
	// after a workload. It applies the patch of the plugin to the pods. The
	// pod runs once on its node. The core sets `nodeName`,
	// `restartPolicy: Never`, `backoffLimit: 0` for a Job, and
	// `activeDeadlineSeconds` to the timeout. It also adds a toleration of all
	// the NoExecute taints, and sets the `priorityClassName` of the request.
	//
	// A test container exits 0 when the test passes, 1 when it fails, and 2
	// when it cannot tell. Any other exit code fails the test. The container
	// can write its result as JSON to its termination message, with an
	// `errorCode`, `metrics` and a `message`.
	//
	// Any other kind is the custom resource of a Kubernetes-native test
	// runner, such as the Certification of NVCRE. The core writes the names
	// of the nodes of the run at `nodesPath`, and reads the outcome from
	// `successCondition` and `failureCondition`. The template holds the rest
	// of the run, such as the thresholds of the test. The core deletes a
	// resource that runs longer than the timeout.
	// +kubebuilder:validation:EmbeddedResource
	// +kubebuilder:pruning:PreserveUnknownFields
	//nolint:lll // kubebuilder marker must stay on one line
	// +kubebuilder:validation:XValidation:rule="has(self.apiVersion) && has(self.kind)",message="the template needs apiVersion and kind"
	// +optional
	Template *runtime.RawExtension `json:"template,omitempty"`

	// NodesPath is the field where the core writes the names of the nodes of
	// the run, as a list, such as `spec.target.nodeNames`. It applies only to
	// the custom resource of a test runner, not to a Job or a Pod.
	// +kubebuilder:validation:MaxLength=256
	// +kubebuilder:validation:Pattern=`^spec(\.[A-Za-z0-9_]+)+$`
	// +optional
	NodesPath string `json:"nodesPath,omitempty"`

	// SuccessCondition is the condition of the custom resource of a test
	// runner that reports that the run passed, such as Succeeded True.
	// +optional
	SuccessCondition *ConditionMatch `json:"successCondition,omitempty"`

	// FailureCondition is the condition of the custom resource of a test
	// runner that reports that the run failed, such as Failed True. The
	// deletion of the resource also fails the run.
	// +optional
	FailureCondition *ConditionMatch `json:"failureCondition,omitempty"`

	// PassIf is a CEL expression that the result of a run must match for the
	// test to pass, such as `double(status.metrics.busbw_gbps) >= 400.0`. It
	// reads the result as the variable `status`, with its `errorCode`,
	// `metrics` and `message`. The core applies it to a Job or a Pod, and a
	// plugin applies it to its own tests. With no expression, the exit code
	// decides. A test runner applies the thresholds of its template.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	PassIf string `json:"passIf,omitempty"`

	// SupportsBatchingNodes is true when one run of the test can test more
	// than one node, such as a collective communication test.
	// +optional
	SupportsBatchingNodes bool `json:"supportsBatchingNodes,omitempty"`

	// MinimumNodesPerBatch is the smallest number of nodes in one run. It
	// must be 1 when the test does not support batches. The default is 1.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	// +optional
	MinimumNodesPerBatch int32 `json:"minimumNodesPerBatch,omitempty"`

	// BatchFailurePolicy is what the core does when the targets of a request
	// cannot give the minimum number of nodes of a batch. Fail fails the
	// request, and Ignore skips the test. The default is Fail.
	// +kubebuilder:default=Fail
	// +optional
	BatchFailurePolicy BatchFailurePolicy `json:"batchFailurePolicy,omitempty"`

	// Timeout is the longest time of one attempt of a run. An attempt that
	// takes longer fails with the reason TestTimeout. The default is 30m.
	// +kubebuilder:default="30m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Retries is how many times the core runs a failed attempt again before
	// the run fails, from 0 to 10.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +optional
	Retries int32 `json:"retries,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationconfiguration_types.go: ConditionMatch

// ConditionMatch is a condition of a resource, with the status that it must
// have.
type ConditionMatch struct {
	// Type is the type of the condition, such as Succeeded.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=316
	// +required
	Type string `json:"type"`

	// Status is the status that the condition must have: True, False or
	// Unknown.
	// +kubebuilder:validation:Enum=True;False;Unknown
	// +required
	Status metav1.ConditionStatus `json:"status"`
}

// +kubebuilder:object:root=true

// ValidationTestList is a list of ValidationTests.
type ValidationTestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ValidationTest `json:"items"`
}
