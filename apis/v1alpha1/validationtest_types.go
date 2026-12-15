package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// BatchFailurePolicy is what the core does with a test that cannot get the
// minimum number of nodes of a batch.
// +kubebuilder:validation:Enum=Fail;Ignore
type BatchFailurePolicy string

const (
	// BatchFailurePolicyFail fails the ValidationRequest.
	BatchFailurePolicyFail BatchFailurePolicy = "Fail"
	// BatchFailurePolicyIgnore skips the test, and records it in
	// status.skipped of the ValidationRequest. A skipped test does not fail
	// the request.
	BatchFailurePolicyIgnore BatchFailurePolicy = "Ignore"
)

// +kubebuilder:object:root=true
// +kubebuilder:resource:scope=Cluster
// +kubebuilder:printcolumn:name="Plugin",type=string,JSONPath=`.spec.plugin`
// +kubebuilder:printcolumn:name="Template",type=string,JSONPath=`.spec.template.kind`
// +kubebuilder:printcolumn:name="Batching",type=boolean,JSONPath=`.spec.supportsBatchingNodes`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ValidationTest registers an active test: a test that runs a workload on a
// node or a node group to find out if its accelerators are healthy. A
// ValidationRequest names the tests that it runs. A vendor plugin or a cluster
// admin creates the ValidationTests.
//
// A test runs in one of three ways:
//
//   - The core runs the template, a Job or a Pod, on the target.
//   - The plugin prepares the environment of the target, such as the
//     interconnect domain of a node group, and the core runs the template in
//     it. The test names the plugin and has a template.
//   - The plugin runs the test itself, for example when it needs its own
//     orchestrator, such as a JobSet, or runs outside Kubernetes. The test
//     names the plugin and has no template.
//
// It holds a test and its test provider of the ValidationConfiguration of the
// lifecycle-manager of NVSentinel. The template replaces the Go template of
// the provider, and the plugin replaces the providers of other kinds, such as
// the Certification of NVCRE.
type ValidationTest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the test.
	// +required
	Spec ValidationTestSpec `json:"spec"`
}

// ValidationTestSpec is an active test.
// +kubebuilder:validation:XValidation:rule="has(self.template) || has(self.plugin)",message="set template, plugin, or both"
// +kubebuilder:validation:XValidation:rule="(has(self.supportsBatchingNodes) && self.supportsBatchingNodes) || !has(self.minimumNodesPerBatch) || self.minimumNodesPerBatch == 1",message="minimumNodesPerBatch must be 1 when supportsBatchingNodes is false"
type ValidationTestSpec struct {
	// Plugin is the name of the KnowledgePlugin object of the active test
	// plugin. With a template, the plugin prepares the environment of each run
	// and releases it after the run. With no template, the plugin runs the
	// test, and writes its outcome to the ValidationRequest.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Plugin string `json:"plugin,omitempty"`

	// Template is the resource that the core creates for each run of the
	// test: a batch/v1 Job, or a v1 Pod for the tests before and after a
	// workload. The core sets its name, its namespace, the nodes of the run,
	// and the time limit of the run, and applies the patch of the plugin to
	// its pods. A test container exits 0 when the test passes, 1 when it
	// fails, and 2 when it cannot tell. Any other exit code fails the test.
	// The container can write its result as JSON to its termination message:
	// an errorCode, metrics, and a message.
	// +kubebuilder:validation:EmbeddedResource
	// +kubebuilder:pruning:PreserveUnknownFields
	// +kubebuilder:validation:XValidation:rule="has(self.apiVersion) && has(self.kind) && ((self.apiVersion == 'batch/v1' && self.kind == 'Job') || (self.apiVersion == 'v1' && self.kind == 'Pod'))",message="the template must be a batch/v1 Job or a v1 Pod; a plugin runs the tests of other kinds"
	// +optional
	Template *runtime.RawExtension `json:"template,omitempty"`

	// PassIf is a CEL expression that the result of a run must match for the
	// test to pass, for example double(status.metrics.busbw_gbps) >= 400.0.
	// It reads the result as the variable status, with its errorCode, its
	// metrics and its message. The component that runs the test applies it:
	// the core for a template, the plugin otherwise. With no expression, the
	// exit code decides.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	PassIf string `json:"passIf,omitempty"`

	// SupportsBatchingNodes is true when one run of the test can test several
	// nodes, such as a collective communication test.
	// +optional
	SupportsBatchingNodes bool `json:"supportsBatchingNodes,omitempty"`

	// MinimumNodesPerBatch is the smallest number of nodes in one run. It must
	// be 1 when the test does not support batches.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:default=1
	// +optional
	MinimumNodesPerBatch int32 `json:"minimumNodesPerBatch,omitempty"`

	// BatchFailurePolicy is what the core does when the targets of a request
	// cannot give the minimum number of nodes of a batch: Fail fails the
	// request, and Ignore skips the test.
	// +kubebuilder:default=Fail
	// +optional
	BatchFailurePolicy BatchFailurePolicy `json:"batchFailurePolicy,omitempty"`

	// Timeout is the longest time of one attempt of a run. An attempt that
	// takes longer fails with the reason TestTimeout.
	// +kubebuilder:default="30m"
	// +optional
	Timeout *metav1.Duration `json:"timeout,omitempty"`

	// Retries is the number of times that the core runs a failed attempt
	// again before the run fails.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=10
	// +optional
	Retries int32 `json:"retries,omitempty"`
}

// +kubebuilder:object:root=true

// ValidationTestList is a list of ValidationTests.
type ValidationTestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	Items []ValidationTest `json:"items"`
}
