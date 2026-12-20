package evaluator

import (
	"time"

	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
)

// NodeDrainEvaluator decides the drain of a node, and gives the next step of a drain that runs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: NodeDrainEvaluator
type NodeDrainEvaluator struct {
	// reader reads the pods of the node and their ResourceClaims from the cache.
	reader client.Reader
	// clientset force-deletes the pods of the mode Evict that stay too long.
	clientset kubernetes.Interface
	// kinds are the device kinds of the pod device mapper, which a partial drain reads.
	kinds devices.Kinds
	// policies are the PipelinePolicies that decide a drain.
	policies *pipelinepolicy.Policies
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
	// Namespaces are the namespaces of the pods of the node.
	Namespaces []string
	// Timeout is the timeout of the pod policy of the step.
	Timeout time.Duration
	// WaitDelay is the delay of ActionWait in node-drainer, which the drain stage does not use.
	WaitDelay time.Duration
	// PodFilter selects the pods of the mode of the step.
	PodFilter podutil.PodFilter
	// Devices are the devices of a partial drain, the PartialDrainEntity of NVSentinel, or nil for the whole node.
	Devices []v1alpha1.EntitySelector
	// NextDeadline is the first time when a pod of the drain crosses a time limit, or zero for none.
	NextDeadline time.Time
	// Pods are the selected pods of the step, as namespace/name, in their order. The step reads no pod again.
	Pods []string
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
