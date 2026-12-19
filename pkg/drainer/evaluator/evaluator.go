package evaluator

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// NewNodeDrainEvaluator returns the evaluator of the drain sections of policies, with their pod policies in sections.
// It reads the pods with informers.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NewNodeDrainEvaluator
func NewNodeDrainEvaluator(policies *pipelinepolicy.Policies, sections *Sections,
	informers *informers.Informers) *NodeDrainEvaluator {
	return &NodeDrainEvaluator{
		informers: informers,
		policies:  policies,
		sections:  sections,
	}
}

// EvaluateFault decides the drain of a quarantined node with no decision. The rule with the highest priority that
// matches one of failures on the node, and that has a drain section, decides. A section with `enabled: false` stops the
// drain, as a stop rule set of NVSentinel does. A node that no rule matches has no drain either. EvaluateFault writes
// nothing and reads no pod, so the caller records the decision before any drain.
//
// A rule that fails to evaluate could have won. Thus EvaluateFault decides nothing, and returns the error.
//
// node is the cached Node. failures are the failures that the rules read: the open failures of the Incident, or all its
// failures after the resolution.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateFault
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateStop
func (e *NodeDrainEvaluator) EvaluateFault(ctx context.Context, failures []*v1alpha1.IncidentEntry,
	node *v1.Node) (*Decision, error) {
	logger := klog.FromContext(ctx)
	nodeName := node.Name

	winner, evalErr := pipelinepolicy.Decide(e.policies, pipelinepolicy.Drain, failures, node)
	if evalErr != nil {
		logger.Error(evalErr, "Rule evaluation failed", "node", nodeName)

		return nil, fmt.Errorf("evaluate the rules for node %s: %w", nodeName, evalErr)
	}

	if winner.Section == nil {
		logger.V(2).Info("No rule matched, drain will not run", "node", nodeName)

		return &Decision{Stopped: true}, nil
	}

	if !winner.Section.Enabled {
		logger.V(2).Info("Stop rule matched, drain will not run", "node", nodeName, "rule", winner.Name)

		return &Decision{RuleSet: winner.Name, Stopped: true}, nil
	}

	return &Decision{RuleSet: winner.Name}, nil
}

// ErrRuleGone reports a recorded rule that the PipelinePolicies no longer have with a drain section.
var ErrRuleGone = errors.New("the PipelinePolicies have no drain section in the recorded rule")

// RecordedPodPolicies returns the pod policies of the drain section of the recorded rule ruleSet. Step 2 of the drain
// stage reads them, and step 4 runs the drain with them.
//
// The PipelinePolicies can lose the drain section of the recorded rule. RecordedPodPolicies then returns ErrRuleGone:
// the drain does not choose another rule, and the pass fails until a start of the controller reads the rule again.
// NVSentinel waits with no error for a recorded method that it cannot run.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.guardRecordedDrainMethod
func (e *NodeDrainEvaluator) RecordedPodPolicies(ruleSet string) (*PodPolicyMatcher, error) {
	podPolicies, ok := e.sections.podPolicies[ruleSet]
	if !ok {
		return nil, fmt.Errorf("%w %s", ErrRuleGone, ruleSet)
	}

	return podPolicies, nil
}

// EvaluateRecordedDrain returns the next step of the drain of the node with the pod policies of the recorded rule and
// the recorded devices: an eviction step of the pod policies, or ActionUpdateStatus when no selected pod stays. The
// evaluation can force-delete overdue pods, so call it only after the status records the decision. nil devices is a
// drain of the whole node.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateRecordedDrain
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(ctx context.Context, nodeName string, podPolicies *PodPolicyMatcher,
	devices []v1alpha1.EntitySelector) (*DrainActionResult, error) {
	return e.evaluatePodPolicyActions(ctx, nodeName, podPolicies, devices)
}

// evaluatePodPolicyActions reads each namespace once, and groups the selected pods by mode. It returns the step of
// the first mode that has pods left. When no mode has pods left, the drain ends on this read: a pod that comes later is
// for a later pass. NVSentinel reads the drain scope again before the end. Each step has the next time limit of the
// pods of the drain.
//
// The forced deletion of the overdue pods of the mode Evict is the one action of its pass: the step is then a wait.
// The deletions of the pods queue the next pass, which goes on with the next mode.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
func (e *NodeDrainEvaluator) evaluatePodPolicyActions(ctx context.Context, nodeName string,
	podPolicies *PodPolicyMatcher, devices []v1alpha1.EntitySelector) (*DrainActionResult, error) {
	allNamespaces, err := e.informers.GetNamespacesMatchingPattern(ctx, "*", nodeName)
	if err != nil {
		return nil, fmt.Errorf("find namespaces for pod drain policies: %w", err)
	}

	podsByMode, err := e.listPodsByMode(ctx, allNamespaces, nodeName, podPolicies, devices)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	deadline := nextDeadline(podsByMode, len(devices) == 0, now)

	for _, candidate := range candidates(podsByMode) {
		pods := podsByMode[candidate.mode]
		if len(pods) == 0 {
			continue
		}

		filter := podModeFilter(podPolicies, &candidate.mode)
		if deleted, err := e.deleteOverdueEvictions(ctx, allNamespaces, nodeName, candidate.mode, pods, devices,
			filter, now); deleted {
			return waitAfterDeletion(deadline, err)
		}

		return &DrainActionResult{
			Action: candidate.action, Namespaces: allNamespaces, Timeout: candidate.mode.timeout, PodFilter: filter,
			Devices: devices, NextDeadline: deadline, Pods: podNames(pods),
		}, nil
	}

	return &DrainActionResult{Action: ActionUpdateStatus}, nil
}

// deleteOverdueEvictions force-deletes the pods of the mode Evict when one of them stays longer than its grace period
// and timeout after its deletion, with CheckIfObservedPodsAreEvictedInImmediateMode. It reports whether it deleted
// them. It returns an error when the deletion leaves pods of the mode. A deletion is an API action, not a change of
// fields, so it has no server-side apply. Only step 4 of the drain stage calls it, through EvaluateRecordedDrain.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
func (e *NodeDrainEvaluator) deleteOverdueEvictions(ctx context.Context, namespaces []string, nodeName string,
	mode podMode, pods []*v1.Pod, devices []v1alpha1.EntitySelector, filter informers.PodFilter,
	now time.Time) (bool, error) {
	if mode.mode != v1alpha1.DrainModeEvict || !informers.EvictionOverdue(pods, mode.timeout, now) {
		return false, nil
	}

	if !e.informers.CheckIfObservedPodsAreEvictedInImmediateMode(ctx, namespaces, nodeName, mode.timeout, pods,
		devices, filter) {
		return true, fmt.Errorf("the forced deletion left pods of the mode Evict on node %s", nodeName)
	}

	return true, nil
}

// waitAfterDeletion returns the step after a forced deletion: a wait, because the deletion is the one action of the
// pass. The deletions of the pods queue the next pass.
func waitAfterDeletion(deadline time.Time, err error) (*DrainActionResult, error) {
	if err != nil {
		return nil, err
	}

	return &DrainActionResult{Action: ActionWait, NextDeadline: deadline}, nil
}

// nextDeadline returns the first time after now when a pod of podsByMode crosses a time limit of the drain. It returns
// the zero time when no limit comes. fullDrain is true for a drain of the whole node.
func nextDeadline(podsByMode map[podMode][]*v1.Pod, fullDrain bool, now time.Time) time.Time {
	var next time.Time

	for _, pods := range podsByMode {
		for _, pod := range pods {
			if limit, ok := informers.NextTimeLimit(pod, fullDrain, now); ok && (next.IsZero() || limit.Before(next)) {
				next = limit
			}
		}
	}

	return next
}

// candidate is the mode of a group of pods, with its action.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
type candidate struct {
	mode   podMode
	action DrainAction
}

// candidates returns the modes in the order of NVSentinel: Evict, then DeleteAfterTimeout, then WaitForCompletion.
// Each timeout of DeleteAfterTimeout is a candidate of its own, the shortest first: the timeouts count from the start
// of the drain, so the groups that wait longer have more time left.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
func candidates(podsByMode map[podMode][]*v1.Pod) []candidate {
	list := []candidate{{mode: podMode{mode: v1alpha1.DrainModeEvict}, action: ActionEvictImmediate}}

	var timeouts []podMode

	for mode := range podsByMode {
		if mode.mode == v1alpha1.DrainModeDeleteAfterTimeout {
			timeouts = append(timeouts, mode)
		}
	}

	slices.SortFunc(timeouts, func(a, b podMode) int { return cmp.Compare(a.timeout, b.timeout) })

	for _, mode := range timeouts {
		list = append(list, candidate{mode: mode, action: ActionEvictWithTimeout})
	}

	return append(list, candidate{mode: podMode{mode: v1alpha1.DrainModeWaitForCompletion},
		action: ActionCheckCompletion})
}

// listPodsByMode reads each namespace once, and groups the pods by the mode of the first pod policy that selects
// them.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.listPodsByMode
func (e *NodeDrainEvaluator) listPodsByMode(ctx context.Context, namespaces []string, nodeName string,
	podPolicies *PodPolicyMatcher, devices []v1alpha1.EntitySelector) (map[podMode][]*v1.Pod, error) {
	podsByMode := make(map[podMode][]*v1.Pod)

	for _, namespace := range namespaces {
		pods, err := e.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, devices,
			podModeFilter(podPolicies, nil))
		if err != nil {
			return nil, fmt.Errorf("list pods for drain policies in namespace %q: %w", namespace, err)
		}

		for _, pod := range pods {
			mode, matches := podPolicies.Match(pod)
			if !matches {
				continue
			}

			podsByMode[mode] = append(podsByMode[mode], pod)
		}
	}

	return podsByMode, nil
}

// podModeFilter selects the pods of mode. A nil mode selects the whole drain scope.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.podModeFilter
func podModeFilter(podPolicies *PodPolicyMatcher, mode *podMode) informers.PodFilter {
	return func(pod *v1.Pod) bool {
		selected, matches := podPolicies.Match(pod)

		return matches && (mode == nil || selected == *mode)
	}
}

// podNames returns the names of pods as namespace/name, in their order.
func podNames(pods []*v1.Pod) []string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Namespace+"/"+pod.Name)
	}

	slices.Sort(names)

	return names
}
