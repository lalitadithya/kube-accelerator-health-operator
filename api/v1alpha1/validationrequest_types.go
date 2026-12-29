package v1alpha1

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// EntityKindNodeGroup is the kind of a node group in an EntitySelector, whose match is a node label.
const EntityKindNodeGroup = "NodeGroup"

// ValidationTestLabel is the label, with the value "true", of the test Pod or Job of a ValidationRequest and its pods.
const ValidationTestLabel = "accelerator-health.node.x-k8s.io/validation-test"

// ConditionValidated is the state of a ValidationRequest, InProgress, Succeeded or Failed, with the error of a pass.
const ConditionValidated = "Validated"

// The conditions of a test group of a ValidationRequest, which the plugin of its tests sets.
const (
	// ConditionEnvironmentReady is True when the plugin prepared the environment of the run and the patch of its pods.
	ConditionEnvironmentReady = "EnvironmentReady"
	// ConditionEnvironmentReleased is True when the plugin released the environment, after the test pods exited.
	ConditionEnvironmentReleased = "EnvironmentReleased"
)

// The reasons of EnvironmentReady when it is False.
const (
	// ReasonBusy is the reason of a plugin whose environment is in use by another run.
	ReasonBusy = "Busy"
	// ReasonNotUsable is the reason of a plugin whose environment cannot run the tests.
	ReasonNotUsable = "NotUsable"
)

// ValidationTrigger is what caused a ValidationRequest.
// +kubebuilder:validation:Enum=OnDemand;NewNode;Periodic;Postflight;Revalidation
type ValidationTrigger string

const (
	// ValidationTriggerOnDemand is a request of a cluster admin.
	ValidationTriggerOnDemand ValidationTrigger = "OnDemand"
	// ValidationTriggerNewNode is the validation of new nodes before they accept workloads.
	ValidationTriggerNewNode ValidationTrigger = "NewNode"
	// ValidationTriggerPeriodic is a run on idle nodes at the interval of a LifecyclePolicy.
	ValidationTriggerPeriodic ValidationTrigger = "Periodic"
	// ValidationTriggerPostflight is a run on the hardware of a workload that failed, after the workload released it.
	ValidationTriggerPostflight ValidationTrigger = "Postflight"
	// ValidationTriggerRevalidation is the validation of a quarantined node before it returns to service.
	ValidationTriggerRevalidation ValidationTrigger = "Revalidation"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: Phase

// ValidationPhase is the state of a ValidationRequest, of a test group, or of an attempt.
// +kubebuilder:validation:Enum=Pending;Running;Succeeded;Failed
type ValidationPhase string

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: PhasePending
const (
	// ValidationPhasePending is a request, a test group or an attempt that did not start yet.
	ValidationPhasePending ValidationPhase = "Pending"
	// ValidationPhaseRunning is a request, a test group or an attempt that runs.
	ValidationPhaseRunning ValidationPhase = "Running"
	// ValidationPhaseSucceeded is a request, a test group or an attempt that succeeded.
	ValidationPhaseSucceeded ValidationPhase = "Succeeded"
	// ValidationPhaseFailed is a request, a test group or an attempt that failed.
	ValidationPhaseFailed ValidationPhase = "Failed"
)

// ValidationOutcome is the result of a test on a target.
// +kubebuilder:validation:Enum=Passed;Failed;Unknown;Preempted
type ValidationOutcome string

const (
	// ValidationOutcomePassed is a test that passed.
	ValidationOutcomePassed ValidationOutcome = "Passed"
	// ValidationOutcomeFailed is a test that failed.
	ValidationOutcomeFailed ValidationOutcome = "Failed"
	// ValidationOutcomeUnknown is a run with no clear result, such as a test that wrote no result.
	ValidationOutcomeUnknown ValidationOutcome = "Unknown"
	// ValidationOutcomePreempted is a periodic run that a workload preempted.
	ValidationOutcomePreempted ValidationOutcome = "Preempted"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: FailureReason

// ValidationFailureReason is why an attempt of a test group failed.
// +kubebuilder:validation:Enum=TestFailed;TestTimeout;NodeReadinessViolation;NodeDeleted;BatchMinimumNotMet;EnvironmentNotUsable
//
//nolint:lll // kubebuilder marker must stay on one line
type ValidationFailureReason string

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: FailureReasonTestFailed
const (
	// ValidationFailureTestFailed is a test that failed.
	ValidationFailureTestFailed ValidationFailureReason = "TestFailed"
	// ValidationFailureTestTimeout is an attempt longer than the timeout of the test.
	ValidationFailureTestTimeout ValidationFailureReason = "TestTimeout"
	// ValidationFailureNodeReadinessViolation is a node that no longer met its readiness criteria during the attempt.
	ValidationFailureNodeReadinessViolation ValidationFailureReason = "NodeReadinessViolation"
	// ValidationFailureNodeDeleted is a node that someone deleted during the attempt.
	ValidationFailureNodeDeleted ValidationFailureReason = "NodeDeleted"
	// ValidationFailureBatchMinimumNotMet is a test that could not get the minimum number of nodes of a batch.
	ValidationFailureBatchMinimumNotMet ValidationFailureReason = "BatchMinimumNotMet"
	// ValidationFailureEnvironmentNotUsable is an environment that the plugin could not prepare.
	ValidationFailureEnvironmentNotUsable ValidationFailureReason = "EnvironmentNotUsable"
)

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: ValidationRequest

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=vr
// +kubebuilder:printcolumn:name="Trigger",type=string,JSONPath=`.spec.trigger`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// ValidationRequest runs validation tests on nodes and node groups, and records their outcome.
type ValidationRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	// Spec is the tests and their targets.
	// +required
	Spec ValidationRequestSpec `json:"spec"`

	// Status is the progress and the outcome of the tests.
	// +optional
	Status ValidationRequestStatus `json:"status,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: ValidationRequestSpec

// ValidationRequestSpec is the tests to run and their targets.
// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="spec is immutable"
// +kubebuilder:validation:XValidation:rule="!has(self.localizeBy) || (has(self.localizeFaults) && self.localizeFaults)",message="localizeBy needs localizeFaults"
//
//nolint:lll // kubebuilder marker must stay on one line
type ValidationRequestSpec struct {
	// Targets are the nodes, the devices of nodes and the node groups to test.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=1000
	// +listType=atomic
	// +required
	Targets []ValidationTarget `json:"targets"`

	// Tests are the names of the ValidationTests to run on each target.
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=16
	// +listType=set
	// +required
	Tests []string `json:"tests"`

	// Trigger is what caused the request.
	// +kubebuilder:default=OnDemand
	// +optional
	Trigger ValidationTrigger `json:"trigger,omitempty"`

	// PriorityClassName is the PriorityClass of the test pods.
	// +kubebuilder:validation:MaxLength=253
	// +optional
	PriorityClassName string `json:"priorityClassName,omitempty"`

	// PublishIncident is true when the core reports a target that fails a test as an incident.
	// +optional
	PublishIncident bool `json:"publishIncident,omitempty"`

	// LocalizeFaults is true when the core looks for the node or the sub-group at fault in a failed node group.
	// +optional
	LocalizeFaults bool `json:"localizeFaults,omitempty"`

	// LocalizeBy are the node label keys that divide a node group into sub-groups, one key for each level.
	// +kubebuilder:validation:MaxItems=8
	// +listType=atomic
	// +optional
	LocalizeBy []string `json:"localizeBy,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: NodeSpec

// ValidationTarget is a node, a device of a node, or a node group to test.
// +kubebuilder:validation:XValidation:rule="has(self.name) != has(self.selector)",message="set exactly one of name and selector"
// +kubebuilder:validation:XValidation:rule="!has(self.selector) || self.selector.kind == 'NodeGroup'",message="the selector must select a NodeGroup"
// +kubebuilder:validation:XValidation:rule="!has(self.device) || has(self.name)",message="a device needs its node name"
//
//nolint:lll // kubebuilder marker must stay on one line
//nolint:lll // kubebuilder marker must stay on one line
type ValidationTarget struct {
	// Name is the name of a node.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	// +optional
	Name string `json:"name,omitempty"`

	// Selector selects a node group: the kind NodeGroup, and the label of its nodes, such as `rack=rack-10`.
	// +optional
	Selector *EntitySelector `json:"selector,omitempty"`

	// Device selects one device of the node of name, such as a GPU, to test in place of the whole node.
	// +optional
	Device *EntitySelector `json:"device,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: ValidationRequestStatus

// ValidationRequestStatus is the progress and the outcome of the tests of a ValidationRequest.
type ValidationRequestStatus struct {
	// Phase is Pending, Running, Succeeded or Failed.
	// +optional
	Phase ValidationPhase `json:"phase,omitempty"`

	// StartTime is the time when the core started the request.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// CompletionTime is the time when the request succeeded or failed.
	// +optional
	CompletionTime *metav1.Time `json:"completionTime,omitempty"`

	// TestGroups are the runs of the tests, each on a group of nodes.
	// +listType=map
	// +listMapKey=name
	// +optional
	TestGroups []TestGroupStatus `json:"testGroups,omitempty"`

	// Results are the outcome of each test on each target, and on each node or sub-group at fault.
	// +listType=atomic
	// +optional
	Results []ValidationResult `json:"results,omitempty"`

	// Skipped are the nodes and the tests that the core did not run.
	// +optional
	Skipped *SkippedStatus `json:"skipped,omitempty"`

	// Conditions report the state of the request: Validated, which the validation controller writes.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: TestGroupStatus

// TestGroupStatus is one run of tests on a group of nodes: a node, a batch, a node group, or a sub-group of it.
type TestGroupStatus struct {
	// Name identifies the group in the request, and names the test objects of its attempts.
	// +required
	Name string `json:"name"`

	// Target is the target of the request that the group tests: a node name, a node group label, or none for a batch.
	// +optional
	Target string `json:"target,omitempty"`

	// Tests are the tests of the group.
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`

	// Nodes are the nodes of the group.
	// +listType=atomic
	// +optional
	Nodes []string `json:"nodes,omitempty"`

	// Phase is Pending, Running, Succeeded or Failed.
	// +optional
	Phase ValidationPhase `json:"phase,omitempty"`

	// Attempts are the attempts of the run, the latest attempt last.
	// +listType=atomic
	// +optional
	Attempts []AttemptStatus `json:"attempts,omitempty"`

	// Conditions are EnvironmentReady and EnvironmentReleased, which the plugin of the tests sets.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Patch is the strategic merge patch for the pods of the run, which the plugin sets with EnvironmentReady.
	// +kubebuilder:pruning:PreserveUnknownFields
	// +optional
	Patch *runtime.RawExtension `json:"patch,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: AttemptStatus

// AttemptStatus is one attempt of a test group.
type AttemptStatus struct {
	// ObjectName is the name of the test object of the attempt: a Job, a Pod, or the custom resource of a test runner.
	// +optional
	ObjectName string `json:"objectName,omitempty"`

	// ObjectAPIVersion is the API version of the test object of the attempt.
	// +kubebuilder:validation:MaxLength=317
	// +optional
	ObjectAPIVersion string `json:"objectAPIVersion,omitempty"`

	// ObjectKind is the kind of the test object of the attempt.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	ObjectKind string `json:"objectKind,omitempty"`

	// Phase is Pending, Running, Succeeded or Failed.
	// +optional
	Phase ValidationPhase `json:"phase,omitempty"`

	// FailureReason is why the attempt failed.
	// +optional
	FailureReason ValidationFailureReason `json:"failureReason,omitempty"`

	// FailedNodes are the nodes that caused the failure of the attempt.
	// +listType=atomic
	// +optional
	FailedNodes []string `json:"failedNodes,omitempty"`

	// StartTime is the time when the attempt started.
	// +optional
	StartTime *metav1.Time `json:"startTime,omitempty"`

	// EndTime is the time when the attempt ended.
	// +optional
	EndTime *metav1.Time `json:"endTime,omitempty"`
}

// ValidationResult is the outcome of a test on a target.
type ValidationResult struct {
	// Target is a node name, or the label of a node group or of a sub-group.
	// +required
	Target string `json:"target"`

	// Test is the name of the ValidationTest.
	// +required
	Test string `json:"test"`

	// Outcome is Passed, Failed, Unknown or Preempted.
	// +required
	Outcome ValidationOutcome `json:"outcome"`

	// ErrorCode is the error code that the test reported.
	// +optional
	ErrorCode string `json:"errorCode,omitempty"`

	// Metrics are the measurements that the test reported.
	// +kubebuilder:validation:MaxProperties=32
	// +optional
	Metrics map[string]string `json:"metrics,omitempty"`

	// Message is the message that the test reported.
	// +optional
	Message string `json:"message,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: SkippedStatus

// SkippedStatus is the nodes and the tests that the core did not run.
type SkippedStatus struct {
	// Nodes are the nodes that no longer exist.
	// +listType=atomic
	// +optional
	Nodes []string `json:"nodes,omitempty"`

	// Tests are the tests that could not get the minimum number of nodes of a batch, with the policy Ignore.
	// +listType=atomic
	// +optional
	Tests []string `json:"tests,omitempty"`
}

// NVSentinel: lifecycle-manager/api/v1alpha1/validationrequest_types.go: ValidationRequestList

// +kubebuilder:object:root=true

// ValidationRequestList is a list of ValidationRequests.
type ValidationRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`

	// Items are the ValidationRequests.
	Items []ValidationRequest `json:"items"`
}
