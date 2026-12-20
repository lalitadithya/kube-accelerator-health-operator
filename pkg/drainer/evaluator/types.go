package evaluator

import (
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// NodeDrainEvaluator decides the drain of a node, and gives the next step of a drain that runs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: NodeDrainEvaluator
type NodeDrainEvaluator struct {
	// informers reads the pods of the node.
	informers *informers.Informers
	// policies are the PipelinePolicies that decide a drain.
	policies *pipelinepolicy.Policies
	// sections are the drain sections of the policies, with their compiled pod policies.
	sections *Sections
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
	PodFilter informers.PodFilter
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

// Decision is the drain decision of a node: the rule that decides it, and whether the drain stops.
// NVSentinel: data-models/protobufs/health_event.proto: DrainDecision
type Decision struct {
	// RuleSet is the rule that decides, or empty when no rule with a drain section matches.
	RuleSet string
	// Stopped is true when the drain does not run.
	Stopped bool
}
