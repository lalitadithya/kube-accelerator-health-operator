// Package evaluator decides the drain of a node and its next step, as the
// drain sections of the PipelinePolicies say. It ports the evaluator of
// node-drainer for the built-in drain of the whole node or of the pods of the
// failed devices. It supports the modes Evict, DeleteAfterTimeout and
// WaitForCompletion.
package evaluator

import (
	"time"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// NodeDrainEvaluator decides the drain of a node with the drain sections of the PipelinePolicies. It also gives the
// next step of a drain that runs.
// NVSentinel: node-drainer/pkg/evaluator/types.go: NodeDrainEvaluator
type NodeDrainEvaluator struct {
	informers *informers.Informers
	policies  *pipelinepolicy.Policies
	sections  *Sections
}

// DrainAction is the next step of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: DrainAction
type DrainAction int

// The steps of a drain.
// NVSentinel: node-drainer/pkg/evaluator/types.go: ActionWait
const (
	// ActionWait waits for a change of the pods. The drain stage does not wait for WaitDelay, the delay of
	// node-drainer.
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
	Action     DrainAction
	Namespaces []string
	Timeout    time.Duration
	WaitDelay  time.Duration // for ActionWait
	PodFilter  informers.PodFilter
	// Devices are the devices of a partial drain, the PartialDrainEntity of NVSentinel: the action selects only the
	// pods that use them. nil is a drain of the whole node.
	Devices []v1alpha1.EntitySelector
	// NextDeadline is the first time when a pod of the drain crosses a time limit, such as the end of its grace
	// period. The drain then needs a pass, also when no pod changes. It is zero when no limit comes.
	NextDeadline time.Time
	// Pods are the selected pods of the step, as namespace/name, in their order. The step reads no pod again.
	Pods []string
}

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

// Decision is the drain decision of a node: the rule that decides it, and whether the drain stops. RuleSet is empty
// when no rule with a drain section matches. It keeps only the rule and the stop: the stage has only the built-in
// drain, and the Incident gives the devices.
// NVSentinel: data-models/protobufs/health_event.proto: DrainDecision
type Decision struct {
	RuleSet string
	Stopped bool
}
