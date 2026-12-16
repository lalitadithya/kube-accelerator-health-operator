package evaluator

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// NewNodeDrainEvaluator returns the evaluator of the rule sets of policies, which reads the pods with informers.
func NewNodeDrainEvaluator(policies *Policies, informers *informers.Informers) *NodeDrainEvaluator {
	ruleSets := make(map[string]drainRuleSet, len(policies.ruleSets))
	for _, ruleSet := range policies.ruleSets {
		ruleSets[ruleSet.name] = ruleSet
	}

	return &NodeDrainEvaluator{
		informers: informers,
		stopRules: policies.evaluator,
		ruleSets:  ruleSets,
	}
}

// EvaluateFault decides the drain of a quarantined node with no decision. The rule set with the highest priority that
// matches the node decides. A rule set with no pod policy stops the drain, as a stop rule set of NVSentinel does. A
// node that no rule set matches has no drain either. EvaluateFault writes nothing and reads no pod, so the caller
// records the decision before any drain.
//
// node is the cached Node, with the quarantine that the Incident records on top.
func (e *NodeDrainEvaluator) EvaluateFault(ctx context.Context, node *v1.Node) (*Decision, error) {
	logger := klog.FromContext(ctx)
	nodeName := node.Name

	winner, matched, evalErr := e.stopRules.Evaluate(ruleset.Input{Node: node})
	if evalErr != nil {
		logger.Error(evalErr, "Rule set evaluation failed", "node", nodeName)

		return nil, fmt.Errorf("evaluate the rule sets for node %s: %w", nodeName, evalErr)
	}

	if !matched {
		logger.V(2).Info("No rule set matched, drain will not run", "node", nodeName)

		return &Decision{Stopped: true}, nil
	}

	if len(winner.rule.PodPolicies) == 0 {
		logger.V(2).Info("Stop rule set matched, drain will not run", "node", nodeName, "ruleSet", winner.name)

		return &Decision{RuleSet: winner.name, Stopped: true}, nil
	}

	return &Decision{RuleSet: winner.name}, nil
}

// EvaluateRecordedDrain returns the next step of the drain of the node with the recorded rule set and devices: an
// eviction step of the pod policies, or ActionUpdateStatus when no selected pod stays. The evaluation can force-delete
// overdue pods, so call it only after the status records the decision. When the DrainPolicies no longer have the
// recorded rule set, the drain waits, as NVSentinel does for a recorded method that it cannot run. nil devices is a
// drain of the whole node.
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(ctx context.Context, nodeName, ruleSet string,
	devices []v1alpha1.EntitySelector) (*DrainActionResult, error) {
	recorded, ok := e.ruleSets[ruleSet]
	if !ok {
		klog.FromContext(ctx).Error(nil, "Recorded rule set is not in the DrainPolicies", "node", nodeName,
			"ruleSet", ruleSet)

		return &DrainActionResult{Action: ActionWait, WaitDelay: time.Minute}, nil
	}

	return e.evaluatePodPolicyActions(ctx, nodeName, recorded.podPolicies, devices)
}

// evaluatePodPolicyActions reads each namespace once, and groups the selected pods by mode. It returns the step of
// the first mode that has pods left. When no mode has pods left, it reads the whole drain scope again before it
// reports the end.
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

	for _, candidate := range candidates(podsByMode) {
		pods := podsByMode[candidate.mode]
		if len(pods) == 0 {
			continue
		}

		filter := podModeFilter(podPolicies, &candidate.mode)
		if candidate.mode.mode == v1alpha1.DrainModeEvict &&
			e.informers.CheckIfObservedPodsAreEvictedInImmediateMode(ctx, allNamespaces, nodeName,
				candidate.mode.timeout, pods, devices, filter) {
			continue
		}

		return &DrainActionResult{
			Action: candidate.action, Namespaces: allNamespaces, Timeout: candidate.mode.timeout, PodFilter: filter,
			Devices: devices,
		}, nil
	}

	// A cache update can change the drain scope after the first read. Read the scope again before the end of the
	// drain, also after a forced deletion.
	selected := podModeFilter(podPolicies, nil)
	for _, namespace := range allNamespaces {
		pods, err := e.informers.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, devices, selected)
		if err != nil {
			return nil, fmt.Errorf("check remaining selected pods: %w", err)
		}

		if len(pods) > 0 {
			return &DrainActionResult{Action: ActionWait, WaitDelay: time.Second}, nil
		}
	}

	return &DrainActionResult{Action: ActionUpdateStatus}, nil
}

// candidate is the mode of a group of pods, with its action.
type candidate struct {
	mode   podMode
	action DrainAction
}

// candidates returns the modes in the order of NVSentinel: Evict, then DeleteAfterTimeout, then WaitForCompletion.
// Each timeout of DeleteAfterTimeout is a candidate of its own, the shortest first: the timeouts count from the start
// of the drain, so the groups that wait longer have more time left.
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
func podModeFilter(podPolicies *PodPolicyMatcher, mode *podMode) informers.PodFilter {
	return func(pod *v1.Pod) bool {
		selected, matches := podPolicies.Match(pod)

		return matches && (mode == nil || selected == *mode)
	}
}
