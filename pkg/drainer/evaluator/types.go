package evaluator

import (
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// NodeDrainEvaluator decides the drain of a node, and gives the next step of a drain that runs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: NodeDrainEvaluator
type NodeDrainEvaluator struct {
	// reader reads the pods of the node and their ResourceClaims from the cache.
	reader client.Reader
	// clientset force-deletes the overdue pods of the mode Evict.
	clientset kubernetes.Interface
	// kinds are the device kinds of the node-agent, which a partial drain reads.
	kinds incidentv1alpha1.DeviceKinds
	// policies are the PipelinePolicies that decide a drain.
	policies *pipelinepolicy.Policies
	// evictionTimeout is the grace period of an eviction, and the time after it until a forced deletion.
	// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig.EvictionTimeoutInSeconds
	evictionTimeout time.Duration
	// notReadyTimeout is the time after which a drain of the whole node ignores a pod that is not ready.
	// NVSentinel: node-drainer/pkg/config/config.go: TomlConfig.NotReadyTimeoutMinutes
	notReadyTimeout time.Duration
	// testNamespace is the namespace of the test objects of the ValidationRequests, whose labelled pods the drain leaves.
	testNamespace string
}

// DrainAction is the next step of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainAction
type DrainAction int

// The steps of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: ActionWait
const (
	// ActionWait waits for a change of the pods.
	ActionWait DrainAction = iota
	// ActionEvictImmediate evicts the pods of the mode Evict.
	ActionEvictImmediate
	// ActionEvictWithTimeout deletes the pods of the mode DeleteAfterTimeout after their timeout.
	ActionEvictWithTimeout
	// ActionCheckCompletion waits until the pods of the mode WaitForCompletion end.
	ActionCheckCompletion
	// ActionUpdateStatus records the end of the drain: no selected pod stays.
	ActionUpdateStatus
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
	// Pods are the selected pods of the step: the step reads no pod again.
	Pods []*corev1.Pod
	// PodsToDrain are the names of the pods of the mode External by namespace, which go to a drain plugin.
	PodsToDrain map[string][]string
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

// String returns the name of the action, for the logs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainAction.String
func (a DrainAction) String() string {
	if name, ok := drainActionNames[a]; ok {
		return name
	}

	return "Unknown"
}
