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

// EvaluateFault decides the drain of a quarantined node that the drain stage has not decided yet. The rule set with
// the highest priority that matches the node decides: a rule set with no pod policy stops the drain, as a stop rule
// set of NVSentinel does, and a node that no rule set matches is not drained either. It writes nothing and evaluates
// no pod, so the caller records the decision before any drain.
//
// node is the Node of the cache, with the quarantine that the Incident records on top: the cache can lag the update of
// the Node that quarantined it.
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

// EvaluateRecordedDrain returns the next step of a Running drain of the node with the recorded rule set: the next
// eviction step for its pod policies, or ActionUpdateStatus when no selected pod is left. That check can force-delete
// overdue pods, so call it only after the decision is recorded. A recorded rule set that the DrainPolicies no longer
// have waits, as a recorded method that the configuration cannot run does in NVSentinel: the drain does not choose
// another rule set. devices are the recorded devices of a partial drain, and nil a drain of the whole node.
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

// evaluatePodPolicyActions lists each namespace once to group eligible pods by mode,
// then checks the entire selected scope again before reporting success.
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

	// A cache update may change the selected scope after the initial observation.
	// Refresh it before completing the drain, including after force deletion.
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

// listPodsByMode groups one observation of each namespace by its first matching policy.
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

// podModeFilter selects pods assigned to mode; a nil mode selects the whole drain scope.
func podModeFilter(podPolicies *PodPolicyMatcher, mode *podMode) informers.PodFilter {
	return func(pod *v1.Pod) bool {
		selected, matches := podPolicies.Match(pod)

		return matches && (mode == nil || selected == *mode)
	}
}
