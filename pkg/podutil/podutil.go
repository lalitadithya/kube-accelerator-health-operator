package podutil

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/resourceclaimutil"
)

// ErrDisruptionBudget reports that a PodDisruptionBudget refused each eviction that failed: the drain waits for it.
var ErrDisruptionBudget = errors.New("the PodDisruptionBudgets refuse the evictions, so the drain waits")

// PodFilter selects the pods of the drain mode of an action.
// NVSentinel: node-drainer/pkg/informers/informers.go: PodFilter
type PodFilter func(*corev1.Pod) bool

// FindEvictablePodsInNamespaceAndNode returns the cached pods of the node in namespace that the drain of devices moves.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.FindEvictablePodsInNamespaceAndNode
func FindEvictablePodsInNamespaceAndNode(
	ctx context.Context,
	reader client.Reader,
	kinds incidentv1alpha1.DeviceKinds,
	namespace string,
	nodeName string,
	devices []incidentv1alpha1.EntitySelector,
	testNamespace string,
	notReadyTimeout time.Duration,
	now time.Time,
	podFilters ...PodFilter,
) ([]*corev1.Pod, error) {
	list := &corev1.PodList{}

	err := reader.List(ctx, list, client.InNamespace(namespace), client.MatchingFields{healthcache.NodeIndex: nodeName})
	if err != nil {
		return nil, fmt.Errorf("failed to get pods by index: %w", err)
	}

	pods := make([]*corev1.Pod, 0, len(list.Items))

	for idx := range list.Items {
		pod := &list.Items[idx]
		if matchesPodFilters(pod, podFilters) {
			pods = append(pods, pod)
		}
	}

	pods = filterEvictablePods(ctx, pods, len(devices) == 0, testNamespace, notReadyTimeout, now)

	pods, err = resourceclaimutil.FilterPodsUsingDevices(ctx, reader, kinds, pods, devices)
	if err != nil {
		return nil, fmt.Errorf("failed to filter pods using devices: %w", err)
	}

	return pods, nil
}

// matchesPodFilters reports whether every non-nil filter selects the pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: matchesPodFilters
func matchesPodFilters(pod *corev1.Pod, filters []PodFilter) bool {
	for _, filter := range filters {
		if filter != nil && !filter(pod) {
			return false
		}
	}

	return true
}

// filterEvictablePods drops the DaemonSet and pipeline pods, ended pods, and in a full drain stuck or unready pods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterEvictablePods
func filterEvictablePods(
	ctx context.Context,
	pods []*corev1.Pod,
	fullDrain bool,
	testNamespace string,
	notReadyTimeout time.Duration,
	now time.Time,
) []*corev1.Pod {
	logger := klog.FromContext(ctx)
	filteredPods := []*corev1.Pod{}

	for _, pod := range pods {
		if isDaemonSetPod(ctx, pod) {
			continue
		}

		if isPipelinePod(pod, testNamespace) {
			logger.V(5).Info("Ignoring a pod of the pipeline during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName)

			continue
		}

		if pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
			logger.V(5).Info("Ignoring completed pod during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName,
				"phase", pod.Status.Phase)

			continue
		}

		ignoredByFullDrain := fullDrain &&
			(isPodStuckInTerminating(ctx, pod, now) || isPodNotReady(ctx, pod, notReadyTimeout, now))
		if ignoredByFullDrain {
			logger.V(2).Info("Ignoring pod in namespace on node",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName)

			continue
		}

		filteredPods = append(filteredPods, pod)
	}

	return filteredPods
}

// isPipelinePod reports whether the pod is of the pipeline: an Incident owns it, or it is a test pod in testNamespace.
func isPipelinePod(pod *corev1.Pod, testNamespace string) bool {
	_, testLabel := pod.Labels[incidentv1alpha1.ValidationTestLabel]
	validationTestPod := testLabel && pod.Namespace == testNamespace

	return healthcache.IsIncidentOwned(pod.OwnerReferences) || validationTestPod
}

// isDaemonSetPod reports whether a DaemonSet owns the pod, and logs such a pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isDaemonSetPod
func isDaemonSetPod(ctx context.Context, pod *corev1.Pod) bool {
	if healthcache.IsDaemonSetOwned(pod.OwnerReferences) {
		logger := klog.FromContext(ctx)
		logger.V(5).Info("Ignoring DaemonSet pod in namespace on node during eviction check",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"node", pod.Spec.NodeName)

		return true
	}

	return false
}

// isPodStuckInTerminating reports whether the pod still exists at now, after its deletion time: the end of its grace.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodStuckInTerminating
func isPodStuckInTerminating(ctx context.Context, pod *corev1.Pod, now time.Time) bool {
	if pod.DeletionTimestamp == nil {
		return false
	}

	if now.After(pod.DeletionTimestamp.Time) {
		logger := klog.FromContext(ctx)
		logger.V(2).Info("Pod in namespace is stuck in terminating state",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"deletionTimestamp", pod.DeletionTimestamp)

		return true
	}

	return false
}

// isPodNotReady reports whether the condition Ready of the pod is False at now for longer than notReadyTimeout.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodNotReady
func isPodNotReady(ctx context.Context, pod *corev1.Pod, notReadyTimeout time.Duration, now time.Time) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady && condition.Status == corev1.ConditionFalse {
			if condition.LastTransitionTime.Add(notReadyTimeout).Before(now) {
				logger := klog.FromContext(ctx)
				logger.V(2).Info("Pod in namespace is in NotReady state",
					"pod", pod.Name,
					"namespace", pod.Namespace,
					"lastTransitionTime", condition.LastTransitionTime,
					"timeout", notReadyTimeout)

				return true
			}
		}
	}

	return false
}

// EvictAllPodsInImmediateMode requests the eviction of the pods that do not have a deletion time yet, with timeout.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.EvictAllPodsInImmediateMode
func EvictAllPodsInImmediateMode(
	ctx context.Context,
	clientset kubernetes.Interface,
	pods []*corev1.Pod,
	timeout time.Duration,
) error {
	var podsToEvict []*corev1.Pod

	for _, pod := range pods {
		if pod.DeletionTimestamp == nil {
			podsToEvict = append(podsToEvict, pod)
		}
	}

	if len(podsToEvict) == 0 {
		return nil
	}

	if err := evictPods(ctx, clientset, podsToEvict, timeout); err != nil {
		return fmt.Errorf("failed to evict the pods: %w", err)
	}

	return nil
}

// evictPods sends the evictions of the pods with the grace period timeout at the same time, and joins the errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.evictPodsInNamespaceAndNode
func evictPods(ctx context.Context, clientset kubernetes.Interface, pods []*corev1.Pod, timeout time.Duration) error {
	logger := klog.FromContext(ctx)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(ctx context.Context, pod *corev1.Pod) {
			defer wg.Done()

			if err := sendEvictionRequestForPod(ctx, clientset, pod, timeout); err != nil {
				mu.Lock()

				errs = append(errs, err)

				mu.Unlock()

				return
			}

			logger.V(2).Info("Pod eviction initiated for namespace on node",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName)
		}(ctx, pod)
	}

	wg.Wait()

	joined := joinInPodOrder(errs)
	if allBudgetRefusals(errs) {
		return fmt.Errorf("%w: %w", ErrDisruptionBudget, joined)
	}

	return joined
}

// allBudgetRefusals reports whether errs has an error, and a PodDisruptionBudget refused the eviction of each one.
func allBudgetRefusals(errs []error) bool {
	for _, err := range errs {
		if !budgetRefusal(err) {
			return false
		}
	}

	return len(errs) > 0
}

// budgetRefusal reports whether err is the 429 of an eviction that a PodDisruptionBudget refuses.
func budgetRefusal(err error) bool {
	return apierrors.IsTooManyRequests(err) && apierrors.HasStatusCause(err, policyv1.DisruptionBudgetCause)
}

// joinInPodOrder joins errs in the order of their messages, which start with the namespace and the name of the pod.
func joinInPodOrder(errs []error) error {
	slices.SortFunc(errs, func(err, otherErr error) int { return strings.Compare(err.Error(), otherErr.Error()) })

	return errors.Join(errs...)
}

// sendEvictionRequestForPod evicts the pod with the grace period timeout and the preconditions of the observation.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.sendEvictionRequestForPod
func sendEvictionRequestForPod(
	ctx context.Context,
	clientset kubernetes.Interface,
	pod *corev1.Pod,
	timeout time.Duration,
) error {
	eviction := &policyv1.Eviction{
		Name:      pod.Name,
		Namespace: pod.Namespace,
		DeleteOptions: &metav1.DeleteOptions{
			GracePeriodSeconds: new(int64(timeout.Seconds())),
			Preconditions:      podDeletionPreconditions(pod),
		},
	}

	err := clientset.PolicyV1().
		Evictions(pod.Namespace).
		Evict(ctx, eviction)
	evictions.WithLabelValues(evictionResult(err)).Inc()

	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("failed to evict pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	return nil
}

// DeletePodsAfterTimeout force-deletes the pods when timeout after startedAt is over at now, and else logs them.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.DeletePodsAfterTimeout
func DeletePodsAfterTimeout(
	ctx context.Context,
	clientset kubernetes.Interface,
	pods []*corev1.Pod,
	timeout time.Duration,
	startedAt time.Time,
	now time.Time,
) error {
	logger := klog.FromContext(ctx)

	drainTimeout := getNodeDrainTimeout(timeout, startedAt, now)
	if drainTimeout <= 0 {
		drainTimeouts.Inc()
		logger.V(2).Info("Timeout reached for node, force deleting remaining pods", "count", len(pods))

		if err := ForceDeletePods(ctx, clientset, pods); err != nil {
			return fmt.Errorf("failed to force-delete the pods: %w", err)
		}

		logger.V(2).Info("Force deleted pods on node", "count", len(pods))

		return nil
	}

	logger.V(2).Info("Still waiting for pods to finish",
		"count", len(pods),
		"timeout", drainTimeout,
		"forceDeleteAt", startedAt.Add(timeout))

	return nil
}

// getNodeDrainTimeout returns the time that is left at now until timeout after startedAt.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getNodeDrainTimeout
func getNodeDrainTimeout(timeout time.Duration, startedAt time.Time, now time.Time) time.Duration {
	elapsed := now.Sub(startedAt)

	return timeout - elapsed
}

// ForceDeletePods deletes the pods with no grace period and the preconditions of each observation; joins the errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.forceDeletePods
func ForceDeletePods(ctx context.Context, clientset kubernetes.Interface, pods []*corev1.Pod) error {
	logger := klog.FromContext(ctx)
	noGracePeriod := int64(0)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(pod *corev1.Pod) {
			defer wg.Done()

			err := clientset.CoreV1().
				Pods(pod.Namespace).
				Delete(ctx, pod.Name, metav1.DeleteOptions{
					GracePeriodSeconds: &noGracePeriod,
					Preconditions:      podDeletionPreconditions(pod),
				})
			if err != nil {
				if !apierrors.IsNotFound(err) {
					mu.Lock()

					errs = append(errs, fmt.Errorf("failed to delete pod %s/%s: %w", pod.Namespace, pod.Name, err))

					mu.Unlock()
				}
			} else {
				forceDeletions.WithLabelValues(pod.Namespace).Inc()
				logger.V(2).Info("Force deleted pod in namespace",
					"pod", pod.Name,
					"namespace", pod.Namespace)
			}
		}(pod)
	}

	wg.Wait()

	return joinInPodOrder(errs)
}

// podDeletionPreconditions returns the UID and the resourceVersion of the observed pod as deletion preconditions.
// NVSentinel: node-drainer/pkg/informers/informers.go: podDeletionPreconditions
func podDeletionPreconditions(pod *corev1.Pod) *metav1.Preconditions {
	preconditions := &metav1.Preconditions{}
	if pod.UID != "" {
		preconditions.UID = new(pod.UID)
	}

	if pod.ResourceVersion != "" {
		preconditions.ResourceVersion = new(pod.ResourceVersion)
	}

	return preconditions
}

// Namespaces returns the sorted namespaces of the cached pods of the node.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.GetNamespacesMatchingPattern
func Namespaces(ctx context.Context, reader client.Reader, nodeName string) ([]string, error) {
	list := &corev1.PodList{}

	err := reader.List(ctx, list, client.MatchingFields{healthcache.NodeIndex: nodeName})
	if err != nil {
		return nil, fmt.Errorf("failed to list the pods of node %s: %w", nodeName, err)
	}

	namespaces := make([]string, 0, len(list.Items))
	for i := range list.Items {
		namespaces = append(namespaces, list.Items[i].Namespace)
	}

	slices.Sort(namespaces)

	return slices.Compact(namespaces), nil
}
