package evaluator

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/podutil"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/resourceclaimutil"
)

// NewNodeDrainEvaluator returns an evaluator of policies that reads the pods with reader, and deletes with clientset.
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NewNodeDrainEvaluator
func NewNodeDrainEvaluator(
	policies *pipelinepolicy.Policies,
	reader client.Reader,
	clientset kubernetes.Interface,
	kinds incidentv1alpha1.DeviceKinds,
	evictionTimeout time.Duration,
	notReadyTimeout time.Duration,
	testNamespace string,
) *NodeDrainEvaluator {
	return &NodeDrainEvaluator{
		reader:          reader,
		clientset:       clientset,
		kinds:           kinds,
		policies:        policies,
		evictionTimeout: evictionTimeout,
		notReadyTimeout: notReadyTimeout,
		testNamespace:   testNamespace,
	}
}

// PlanSection returns the drain section and the policy of the rule that decides the drain of entry on node, or nil.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateFault
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateStop
func (e *NodeDrainEvaluator) PlanSection(
	ctx context.Context,
	entry *incidentv1alpha1.IncidentEntry,
	node *corev1.Node,
) (*incidentv1alpha1.DrainSection, string, error) {
	logger := klog.FromContext(ctx)

	winner, err := pipelinepolicy.Decide(ctx, e.policies, pipelinepolicy.Drain, entry, node)
	if err != nil {
		return nil, "", fmt.Errorf("failed to evaluate the drain rules: %w", err)
	}

	switch {
	case winner.Section == nil:
		logger.V(2).Info("No rule matched, drain will not run", "node", node.Name, "entryType", entry.Type)

		return nil, "", nil
	case !winner.Section.Enabled:
		logger.V(2).Info("Stop rule matched, drain will not run", "node", node.Name, "rule", winner.Name)

		return nil, "", nil
	default:
		return winner.Section, winner.Policy, nil
	}
}

// EvaluateRecordedDrain returns the step of the first mode with pods left at now, and deletes overdue Evict pods.
// NVSentinel: node-drainer/pkg/evaluator/nodestore.go: NodeDrainEvaluator.EvaluateRecordedDrain
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func (e *NodeDrainEvaluator) EvaluateRecordedDrain(
	ctx context.Context,
	nodeName string,
	podPolicies *PodPolicyMatcher,
	devices []incidentv1alpha1.EntitySelector,
	now time.Time,
) (*DrainActionResult, error) {
	logger := klog.FromContext(ctx)

	allNamespaces, err := podutil.Namespaces(ctx, e.reader, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to find the namespaces of the pods of the node: %w", err)
	}

	podsByMode, err := e.listPodsByMode(ctx, allNamespaces, nodeName, podPolicies, devices, now)
	if err != nil {
		return nil, fmt.Errorf("failed to group the pods of the node by mode: %w", err)
	}

	deadline := e.nextDeadline(podsByMode, len(devices) == 0, now)
	external := podsToDrain(podsByMode[podMode{mode: incidentv1alpha1.DrainModeExternal}])

	for _, candidate := range e.candidates(podsByMode) {
		pods := podsByMode[candidate.mode]
		if len(pods) == 0 {
			continue
		}

		var overduePods []*corev1.Pod
		if candidate.mode.mode == incidentv1alpha1.DrainModeEvict {
			overduePods = podutil.OverduePods(pods, candidate.timeout, now)
		}

		if len(overduePods) > 0 {
			logger.V(2).Info("Pods on node exceeded timeout, attempting force deletion",
				"node", nodeName,
				"pods", len(overduePods))

			if err := podutil.ForceDeletePods(ctx, e.clientset, overduePods); err != nil {
				return nil, fmt.Errorf("failed to force-delete the overdue pods of the mode Evict: %w", err)
			}
		}

		return &DrainActionResult{
			Action:       candidate.action,
			Timeout:      candidate.timeout,
			NextDeadline: deadline,
			Pods:         pods,
			PodsToDrain:  external,
		}, nil
	}

	return &DrainActionResult{Action: ActionUpdateStatus, PodsToDrain: external}, nil
}

// podsToDrain returns the names of the pods by namespace, as the DrainRequest of a drain plugin lists them.
// NVSentinel: node-drainer/pkg/reconciler/reconciler.go: Reconciler.podsToDrain
func podsToDrain(pods []*corev1.Pod) map[string][]string {
	byNamespace := make(map[string][]string)

	for _, pod := range pods {
		byNamespace[pod.Namespace] = append(byNamespace[pod.Namespace], pod.Name)
	}

	return byNamespace
}

// nextDeadline returns the first time after now when a pod of podsByMode crosses a time limit, or the zero time.
func (e *NodeDrainEvaluator) nextDeadline(
	podsByMode map[podMode][]*corev1.Pod,
	fullDrain bool,
	now time.Time,
) time.Time {
	evictPods := podsByMode[podMode{mode: incidentv1alpha1.DrainModeEvict}]
	next, _ := podutil.NextOverdueTime(evictPods, e.evictionTimeout, now)

	if !fullDrain {
		return next
	}

	for _, pods := range podsByMode {
		for _, pod := range pods {
			limit, ok := podutil.NextTimeLimit(pod, e.notReadyTimeout, now)

			comesFirst := ok && (next.IsZero() || limit.Before(next))
			if comesFirst {
				next = limit
			}
		}
	}

	return next
}

// candidate is the mode of a group of pods, with its action and the timeout of the action.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
type candidate struct {
	// mode is the mode of the pods.
	mode podMode
	// action is the step of the mode.
	action DrainAction
	// timeout is the eviction timeout for the mode Evict, and the timeout of the pod policy for DeleteAfterTimeout.
	timeout time.Duration
}

// candidates returns the modes in the order of the steps: Evict, DeleteAfterTimeout by timeout, WaitForCompletion.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.evaluatePodPolicyActions
func (e *NodeDrainEvaluator) candidates(podsByMode map[podMode][]*corev1.Pod) []candidate {
	ordered := []candidate{{
		mode:    podMode{mode: incidentv1alpha1.DrainModeEvict},
		action:  ActionEvictImmediate,
		timeout: e.evictionTimeout,
	}}

	var timeouts []podMode

	for mode := range podsByMode {
		if mode.mode == incidentv1alpha1.DrainModeDeleteAfterTimeout {
			timeouts = append(timeouts, mode)
		}
	}

	slices.SortFunc(timeouts, func(mode, otherMode podMode) int { return cmp.Compare(mode.timeout, otherMode.timeout) })

	for _, mode := range timeouts {
		ordered = append(ordered, candidate{
			mode:    mode,
			action:  ActionEvictWithTimeout,
			timeout: mode.timeout,
		})
	}

	return append(ordered, candidate{
		mode:   podMode{mode: incidentv1alpha1.DrainModeWaitForCompletion},
		action: ActionCheckCompletion,
	})
}

// listPodsByMode reads each namespace once at now, and groups the pods by the mode of the first pod policy of each.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.listPodsByMode
func (e *NodeDrainEvaluator) listPodsByMode(
	ctx context.Context,
	namespaces []string,
	nodeName string,
	podPolicies *PodPolicyMatcher,
	devices []incidentv1alpha1.EntitySelector,
	now time.Time,
) (map[podMode][]*corev1.Pod, error) {
	podsByMode := make(map[podMode][]*corev1.Pod)

	for _, namespace := range namespaces {
		pods, err := podutil.FindEvictablePodsInNamespaceAndNode(
			ctx,
			e.reader,
			e.kinds,
			namespace,
			nodeName,
			devices,
			e.testNamespace,
			e.notReadyTimeout,
			now,
			podPolicyFilter(podPolicies),
		)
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
func (e *NodeDrainEvaluator) moves(
	ctx context.Context,
	policy compiledPodDrainPolicy,
	pod *corev1.Pod,
	fullDrain bool,
) (bool, error) {
	logger := klog.FromContext(ctx)

	if !policy.onlyDevicePods || !fullDrain {
		return true, nil
	}

	usesDevice, err := resourceclaimutil.UsesDevice(ctx, e.reader, e.kinds, pod)
	if err != nil {
		return false, fmt.Errorf("failed to check the devices of pod %s: %w", pod.Name, err)
	}

	if !usesDevice {
		logger.V(4).Info("Pod stays on the node: its pod policy drains only the pods that use a device",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"node", pod.Spec.NodeName)

		return false, nil
	}

	logger.V(2).Info("Pod is eligible for draining as it uses a configured device",
		"pod", pod.Name,
		"namespace", pod.Namespace,
		"node", pod.Spec.NodeName)

	return true, nil
}

// podPolicyFilter selects the pods of the drain scope: the pods that a pod policy selects.
// NVSentinel: node-drainer/pkg/evaluator/pod_policies.go: NodeDrainEvaluator.podModeFilter
func podPolicyFilter(podPolicies *PodPolicyMatcher) podutil.PodFilter {
	return func(pod *corev1.Pod) bool {
		_, matches := podPolicies.Match(pod)

		return matches
	}
}
