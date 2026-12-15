// Package evaluator decides the drain of a node and its next step, as the
// DrainPolicies say. It is the evaluator of the node-drainer of NVSentinel,
// for the drain by the built-in method of the whole node or of the pods of
// failed devices, with the modes Evict, DeleteAfterTimeout and
// WaitForCompletion.
package evaluator

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

type NodeDrainEvaluator struct {
	informers InformersInterface
	stopRules *ruleset.Evaluator[drainRuleSet]
	ruleSets  map[string]drainRuleSet
}

type InformersInterface interface {
	GetNamespacesMatchingPattern(context.Context, string, string) ([]string, error)
	CheckIfObservedPodsAreEvictedInImmediateMode(context.Context, []string, string, time.Duration, []*v1.Pod,
		[]v1alpha1.EntitySelector, ...informers.PodFilter) bool
	FindEvictablePodsInNamespaceAndNode(context.Context, string, string, []v1alpha1.EntitySelector,
		...informers.PodFilter) ([]*v1.Pod, error)
}

type DrainAction int

const (
	ActionWait DrainAction = iota
	ActionEvictImmediate
	ActionEvictWithTimeout
	ActionCheckCompletion
	ActionUpdateStatus
)

type DrainActionResult struct {
	Action     DrainAction
	Namespaces []string
	Timeout    time.Duration
	WaitDelay  time.Duration // For ActionWait
	PodFilter  informers.PodFilter
	// Devices are the devices of a partial drain, the PartialDrainEntity of NVSentinel: the action selects only the
	// pods that use them. nil is a drain of the whole node.
	Devices []v1alpha1.EntitySelector
}

var drainActionNames = map[DrainAction]string{
	ActionWait:             "Wait",
	ActionEvictImmediate:   "EvictImmediate",
	ActionEvictWithTimeout: "EvictWithTimeout",
	ActionCheckCompletion:  "CheckCompletion",
	ActionUpdateStatus:     "UpdateStatus",
}

func (a DrainAction) String() string {
	if name, ok := drainActionNames[a]; ok {
		return name
	}

	return "Unknown"
}

// Decision is the drain decision of a node: the rule set that decided it, and whether it stops the drain. It is the
// DrainDecision of NVSentinel, for the drain of the whole node by the built-in method.
type Decision struct {
	RuleSet string
	Stopped bool
}
