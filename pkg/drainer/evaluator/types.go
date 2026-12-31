package evaluator

import (
	"time"

	corev1 "k8s.io/api/core/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// DrainActionResult is the next step of a drain, with the pods that it acts on.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainActionResult
type DrainActionResult struct {
	// Action is the next step.
	Action DrainAction
	// Timeout is the eviction timeout of the mode Evict, or the timeout of the pod policy of DeleteAfterTimeout.
	Timeout time.Duration
	// NextDeadline is the first time when a pod of the drain crosses a time limit, or zero for none.
	NextDeadline time.Time
	// StepPods are the selected pods of the step: the step reads no pod again.
	StepPods []*corev1.Pod
	// Pods are the names of the pods of the mode External by namespace, which go to a drain plugin: its request.
	Pods map[string][]string
}

// drainActionNames are the names of the actions in the logs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: drainActionNames
var drainActionNames = map[DrainAction]string{
	ActionWait:             "Wait",
	ActionEvictImmediate:   "EvictImmediate",
	ActionEvictWithTimeout: "EvictWithTimeout",
	ActionCheckCompletion:  "CheckCompletion",
	ActionUpdateStatus:     "UpdateStatus",
}

// candidate is the mode of a group of pods, with its action and the timeout of the action.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
type candidate struct {
	// mode is the mode of the pods.
	mode podMode
	// action is the step of the mode.
	action DrainAction
	// timeout is the eviction timeout for the mode Evict, and the timeout of the pod policy for DeleteAfterTimeout.
	timeout time.Duration
}

// podMode is the mode of the pods of a pod policy, with the timeout of DeleteAfterTimeout.
type podMode struct {
	// mode is the drain mode.
	mode incidentv1alpha1.DrainMode
	// timeout is the timeout of DeleteAfterTimeout.
	timeout time.Duration
}
