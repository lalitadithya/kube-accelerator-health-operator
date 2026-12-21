package evaluator

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
)

// NewNodeDrainEvaluator returns an evaluator of policies that reads the pods with reader, and deletes with clientset.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NewNodeDrainEvaluator
func NewNodeDrainEvaluator(policies *pipelinepolicy.Policies, reader client.Reader, clientset kubernetes.Interface,
	kinds devices.Kinds) *NodeDrainEvaluator {
	return &NodeDrainEvaluator{
		reader:    reader,
		clientset: clientset,
		kinds:     kinds,
		policies:  policies,
	}
}

// PlanSection returns the drain section of the rule that decides the drain of failure on node, or nil when none is on.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateFault
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateStop
func (e *NodeDrainEvaluator) PlanSection(ctx context.Context, failure *v1alpha1.IncidentEntry,
	node *v1.Node) (*v1alpha1.DrainSection, error) {
	logger := klog.FromContext(ctx)

	winner, err := pipelinepolicy.Decide(e.policies, pipelinepolicy.Drain, []*v1alpha1.IncidentEntry{failure}, node)
	if err != nil {
		logger.Error(err, "Rule evaluation failed", "node", node.Name)

		return nil, fmt.Errorf("evaluate the rules for node %s: %w", node.Name, err)
	}

	switch {
	case winner.Section == nil:
		logger.V(2).Info("No rule matched, drain will not run", "node", node.Name, "failure", failure.Type)

		return nil, nil
	case !winner.Section.Enabled:
		logger.V(2).Info("Stop rule matched, drain will not run", "node", node.Name, "rule", winner.Name)

		return nil, nil
	default:
		return winner.Section, nil
	}
}

// EvaluateRecordedDrain returns the step of the first mode with pods left, or ActionUpdateStatus, and can delete pods.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateRecordedDrain
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(ctx context.Context, nodeName string, podPolicies *PodPolicyMatcher,
	devices []v1alpha1.EntitySelector) (*DrainActionResult, error) {
	allNamespaces, err := podutil.GetNamespacesMatchingPattern(ctx, e.reader, "*", nodeName)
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
		if deleted, err := e.deleteOverdueEvictions(ctx, nodeName, candidate.mode, pods, now); deleted {
			return waitAfterDeletion(deadline, err)
		}

		return &DrainActionResult{
			Action: candidate.action, Namespaces: allNamespaces, Timeout: candidate.mode.timeout, PodFilter: filter,
			Devices: devices, NextDeadline: deadline, Pods: podNames(pods),
		}, nil
	}

	return &DrainActionResult{Action: ActionUpdateStatus}, nil
}

// deleteOverdueEvictions force-deletes the pods of the mode Evict when one is overdue; true: the pass waits, no read.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func (e *NodeDrainEvaluator) deleteOverdueEvictions(ctx context.Context, nodeName string, mode podMode,
	pods []*v1.Pod, now time.Time) (bool, error) {
	if mode.mode != v1alpha1.DrainModeEvict || !podutil.EvictionOverdue(pods, mode.timeout, now) {
		return false, nil
	}

	klog.FromContext(ctx).V(2).Info("Pods on node exceeded timeout, attempting force deletion", "node", nodeName)

	if err := podutil.ForceDeletePods(ctx, e.clientset, pods); err != nil {
		return true, fmt.Errorf("failed to force-delete the pods of the mode Evict on node %s: %w", nodeName, err)
	}

	return true, nil
}

// waitAfterDeletion returns a wait after a forced deletion, because the deletion is the one action of the pass.
func waitAfterDeletion(deadline time.Time, err error) (*DrainActionResult, error) {
	if err != nil {
		return nil, err
	}

	return &DrainActionResult{Action: ActionWait, NextDeadline: deadline}, nil
}

// nextDeadline returns the first time after now when a pod of podsByMode crosses a time limit, or the zero time.
func nextDeadline(podsByMode map[podMode][]*v1.Pod, fullDrain bool, now time.Time) time.Time {
	var next time.Time

	for _, pods := range podsByMode {
		for _, pod := range pods {
			if limit, ok := podutil.NextTimeLimit(pod, fullDrain, now); ok && (next.IsZero() || limit.Before(next)) {
				next = limit
			}
		}
	}

	return next
}

// candidate is the mode of a group of pods, with its action.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
type candidate struct {
	// mode is the mode of the pods.
	mode podMode
	// action is the step of the mode.
	action DrainAction
}

// candidates returns the modes in the order of NVSentinel, with each timeout of DeleteAfterTimeout, the shortest first.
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

// listPodsByMode reads each namespace once, and groups the pods by the mode of the first pod policy that selects them.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.listPodsByMode
func (e *NodeDrainEvaluator) listPodsByMode(ctx context.Context, namespaces []string, nodeName string,
	podPolicies *PodPolicyMatcher, devices []v1alpha1.EntitySelector) (map[podMode][]*v1.Pod, error) {
	podsByMode := make(map[podMode][]*v1.Pod)

	for _, namespace := range namespaces {
		pods, err := podutil.FindEvictablePodsInNamespaceAndNode(ctx, e.reader, e.kinds, namespace, nodeName,
			devices, podModeFilter(podPolicies, nil))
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
func podModeFilter(podPolicies *PodPolicyMatcher, mode *podMode) podutil.PodFilter {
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
