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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/resourceclaimutil"
)

// NewNodeDrainEvaluator returns an evaluator of policies that reads the pods with reader, and deletes with clientset.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NewNodeDrainEvaluator
func NewNodeDrainEvaluator(policies *pipelinepolicy.Policies, reader client.Reader, clientset kubernetes.Interface,
	kinds v1alpha1.DeviceKinds) *NodeDrainEvaluator {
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

	winner, err := pipelinepolicy.Decide(ctx, e.policies, pipelinepolicy.Drain, failure, node)
	if err != nil {
		return nil, fmt.Errorf("failed to evaluate the drain rules: %w", err)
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
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(ctx context.Context, nodeName string, podPolicies *PodPolicyMatcher,
	devices []v1alpha1.EntitySelector) (*DrainActionResult, error) {
	allNamespaces, err := podutil.Namespaces(ctx, e.reader, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to find the namespaces of the pods of the node: %w", err)
	}

	podsByMode, err := e.listPodsByMode(ctx, allNamespaces, nodeName, podPolicies, devices)
	if err != nil {
		return nil, fmt.Errorf("failed to group the pods of the node by mode: %w", err)
	}

	now := time.Now()
	deadline := nextDeadline(podsByMode, len(devices) == 0, now)
	external := podsToDrain(podsByMode[podMode{mode: v1alpha1.DrainModeExternal}])

	for _, candidate := range candidates(podsByMode) {
		pods := podsByMode[candidate.mode]
		if len(pods) == 0 {
			continue
		}

		if candidate.mode.mode == v1alpha1.DrainModeEvict && podutil.EvictionOverdue(pods, candidate.mode.timeout, now) {
			klog.FromContext(ctx).V(2).Info("Pods on node exceeded timeout, attempting force deletion", "node", nodeName)

			if err := podutil.ForceDeletePods(ctx, e.clientset, pods); err != nil {
				return nil, fmt.Errorf("failed to force-delete the pods of a step of the mode Evict: %w", err)
			}

			return &DrainActionResult{Action: ActionWait, NextDeadline: deadline, PodsToDrain: external}, nil
		}

		return &DrainActionResult{Action: candidate.action, Timeout: candidate.mode.timeout, NextDeadline: deadline,
			Pods: pods, PodsToDrain: external}, nil
	}

	return &DrainActionResult{Action: ActionUpdateStatus, PodsToDrain: external}, nil
}

// podsToDrain returns the names of the pods by namespace, as the DrainRequest of a drain plugin lists them.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.podsToDrain
func podsToDrain(pods []*v1.Pod) map[string][]string {
	byNamespace := make(map[string][]string)

	for _, pod := range pods {
		byNamespace[pod.Namespace] = append(byNamespace[pod.Namespace], pod.Name)
	}

	return byNamespace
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
			devices, podPolicyFilter(podPolicies))
		if err != nil {
			return nil, fmt.Errorf("failed to list the pods of namespace %s: %w", namespace, err)
		}

		for _, pod := range pods {
			policy, matches := podPolicies.Match(pod)
			if !matches {
				continue
			}

			moves, err := e.moves(ctx, policy, pod, len(devices) == 0)
			if err != nil {
				return nil, fmt.Errorf("failed to check the devices of the pods of namespace %s: %w", namespace, err)
			}

			if moves {
				podsByMode[policy.mode] = append(podsByMode[policy.mode], pod)
			}
		}
	}

	return podsByMode, nil
}

// moves reports whether the drain moves the pod of policy: in a full drain, only a device pod with onlyDevicePods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.FindEvictablePodsInNamespaceAndNode
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterPodsUsingDevices
func (e *NodeDrainEvaluator) moves(ctx context.Context, policy compiledPodDrainPolicy, pod *v1.Pod,
	fullDrain bool) (bool, error) {
	if !policy.onlyDevicePods || !fullDrain {
		return true, nil
	}

	usesDevice, err := resourceclaimutil.UsesDevice(ctx, e.reader, e.kinds, pod)
	if err != nil {
		return false, fmt.Errorf("failed to check the devices of pod %s: %w", pod.Name, err)
	}

	if !usesDevice {
		klog.FromContext(ctx).V(4).Info("Pod stays on the node: its pod policy drains only the pods that use a "+
			"device", "pod", pod.Name, "namespace", pod.Namespace, "node", pod.Spec.NodeName)

		return false, nil
	}

	klog.FromContext(ctx).V(2).Info("Pod is eligible for draining as it uses a configured device", "pod", pod.Name,
		"namespace", pod.Namespace, "node", pod.Spec.NodeName)

	return true, nil
}

// podPolicyFilter selects the pods of the drain scope: the pods that a pod policy selects.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.podModeFilter
func podPolicyFilter(podPolicies *PodPolicyMatcher) podutil.PodFilter {
	return func(pod *v1.Pod) bool {
		_, matches := podPolicies.Match(pod)

		return matches
	}
}
