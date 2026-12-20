package podutil

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/resourceclaimutil"
)

// notReadyTimeout is the time after which a drain of the whole node ignores a pod that is not ready.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodNotReady
const notReadyTimeout = 5 * time.Minute

// PodFilter selects the pods of the drain mode of an action.
// NVSentinel: node-drainer/pkg/informers/informers.go: PodFilter
type PodFilter func(*v1.Pod) bool

// FindEvictablePodsInNamespaceAndNode returns the cached pods of the node in namespace that the drain of devices moves.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.FindEvictablePodsInNamespaceAndNode
func FindEvictablePodsInNamespaceAndNode(ctx context.Context, reader client.Reader, kinds devices.Kinds,
	namespace, nodeName string, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) ([]*v1.Pod, error) {
	list := &v1.PodList{}
	if err := reader.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{cache.NodeIndex: nodeName}); err != nil {
		klog.FromContext(ctx).Error(err, "Failed to get pods by index")
		return nil, fmt.Errorf("failed to get pods by index: %w", err)
	}

	pods := make([]*v1.Pod, 0, len(list.Items))

	for idx := range list.Items {
		pod := &list.Items[idx]
		if matchesPodFilters(pod, podFilters) {
			pods = append(pods, pod)
		}
	}

	pods = filterEvictablePods(ctx, pods, devices)

	pods, err := resourceclaimutil.FilterPodsUsingDevices(ctx, reader, kinds, pods, devices, nodeName)
	if err != nil {
		return nil, fmt.Errorf("failed to filter pods using devices: %w", err)
	}

	return pods, nil
}

// matchesPodFilters reports whether every non-nil filter selects the pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: matchesPodFilters
func matchesPodFilters(pod *v1.Pod, filters []PodFilter) bool {
	for _, filter := range filters {
		if filter != nil && !filter(pod) {
			return false
		}
	}

	return true
}

// filterEvictablePods drops the DaemonSet pods, the completed pods, and in a full drain the stuck or unready pods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterEvictablePods
func filterEvictablePods(ctx context.Context, pods []*v1.Pod, devices []v1alpha1.EntitySelector) []*v1.Pod {
	logger := klog.FromContext(ctx)
	filteredPods := []*v1.Pod{}

	for _, pod := range pods {
		if isDaemonSetPod(ctx, pod) {
			continue
		}

		if pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
			logger.V(5).Info("Ignoring completed pod during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName,
				"phase", pod.Status.Phase)

			continue
		}

		if len(devices) == 0 && (isPodStuckInTerminating(ctx, pod) || isPodNotReady(ctx, pod)) {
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

// isDaemonSetPod reports whether a DaemonSet owns the pod, and logs such a pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isDaemonSetPod
func isDaemonSetPod(ctx context.Context, pod *v1.Pod) bool {
	if cache.IsDaemonSetOwned(pod.OwnerReferences) {
		klog.FromContext(ctx).V(5).Info("Ignoring DaemonSet pod in namespace on node during eviction check",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"node", pod.Spec.NodeName)

		return true
	}

	return false
}

// isPodStuckInTerminating reports whether the pod still exists after its deletion time and its grace period.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodStuckInTerminating
func isPodStuckInTerminating(ctx context.Context, pod *v1.Pod) bool {
	if pod.DeletionTimestamp == nil {
		return false
	}

	gracePeriod := 30
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		gracePeriod = int(*pod.Spec.TerminationGracePeriodSeconds)
	}

	timeoutThreshold := pod.DeletionTimestamp.Add(time.Duration(gracePeriod) * time.Second)

	if time.Now().After(timeoutThreshold) {
		klog.FromContext(ctx).V(2).Info("Pod in namespace is stuck in terminating state",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"deletionTimestamp", pod.DeletionTimestamp,
			"gracePeriod", gracePeriod,
			"timeoutThreshold", timeoutThreshold)

		return true
	}

	return false
}

// isPodNotReady reports whether the condition Ready of the pod is False for longer than notReadyTimeout.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodNotReady
func isPodNotReady(ctx context.Context, pod *v1.Pod) bool {
	for _, condition := range pod.Status.Conditions {
		if condition.Type == v1.PodReady && condition.Status == v1.ConditionFalse {
			if condition.LastTransitionTime.Add(notReadyTimeout).Before(time.Now()) {
				klog.FromContext(ctx).V(2).Info("Pod in namespace is in NotReady state",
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

// EvictAllPodsInImmediateMode requests the eviction of the selected pods that do not have a deletion time yet.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.EvictAllPodsInImmediateMode
func EvictAllPodsInImmediateMode(ctx context.Context, reader client.Reader, clientset kubernetes.Interface,
	kinds devices.Kinds, namespace, nodeName string, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) error {
	logger := klog.FromContext(ctx)

	pods, err := FindEvictablePodsInNamespaceAndNode(ctx, reader, kinds, namespace, nodeName, devices, podFilters...)
	if err != nil {
		logger.Error(err, "Failed to find evictable pods in namespace on node",
			"namespace", namespace,
			"node", nodeName)

		return fmt.Errorf("failed to find evictable pods in namespace %s on node %s: %w", namespace, nodeName, err)
	}

	pods = slices.DeleteFunc(pods, func(pod *v1.Pod) bool { return pod.DeletionTimestamp != nil })
	if len(pods) == 0 {
		return nil
	}

	err = evictPodsInNamespaceAndNode(ctx, clientset, namespace, pods)
	if err != nil {
		logger.Error(err, "Failed to evict pods in namespace on node",
			"namespace", namespace,
			"node", nodeName)

		return fmt.Errorf("failed to evict pods in namespace %s on node %s: %w", namespace, nodeName, err)
	}

	return nil
}

// evictPodsInNamespaceAndNode sends the evictions of the pods at the same time, and joins their errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.evictPodsInNamespaceAndNode
func evictPodsInNamespaceAndNode(ctx context.Context, clientset kubernetes.Interface, namespace string,
	pods []*v1.Pod) error {
	logger := klog.FromContext(ctx)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(ctx context.Context, pod *v1.Pod) {
			defer wg.Done()

			err := sendEvictionRequestForPod(ctx, clientset, namespace, pod)
			if err != nil {
				if apierrors.IsNotFound(err) {
					logger.V(2).Info("Pod already evicted from namespace on node",
						"pod", pod.Name,
						"namespace", pod.Namespace,
						"node", pod.Spec.NodeName)
				} else {
					logger.Error(err, "Failed to evict pod from namespace on node",
						"pod", pod.Name,
						"namespace", pod.Namespace,
						"node", pod.Spec.NodeName)
					mu.Lock()

					errs = append(errs, fmt.Errorf("pod %s/%s: %w", pod.Namespace, pod.Name, err))

					mu.Unlock()
				}
			} else {
				logger.V(2).Info("Pod eviction initiated for namespace on node",
					"pod", pod.Name,
					"namespace", pod.Namespace,
					"node", pod.Spec.NodeName)
			}
		}(ctx, pod)
	}

	wg.Wait()

	return errors.Join(errs...)
}

// sendEvictionRequestForPod evicts the pod with the preconditions of the observation, and returns nil for a gone pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.sendEvictionRequestForPod
func sendEvictionRequestForPod(ctx context.Context, clientset kubernetes.Interface, namespace string,
	pod *v1.Pod) error {
	eviction := &policyv1.Eviction{
		Name:      pod.Name,
		Namespace: namespace,
		DeleteOptions: &metav1.DeleteOptions{
			Preconditions: podDeletionPreconditions(pod),
		},
	}

	err := clientset.PolicyV1().Evictions(pod.Namespace).Evict(ctx, eviction)
	evictions.WithLabelValues(evictionResult(err)).Inc()

	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("error evicting pod %s from namespace %s: %w", pod.Name, pod.Namespace, err)
	}

	return nil
}

// DeletePodsAfterTimeout force-deletes the selected pods when timeout after startedAt is over, and else logs them.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.DeletePodsAfterTimeout
func DeletePodsAfterTimeout(ctx context.Context, reader client.Reader, clientset kubernetes.Interface,
	kinds devices.Kinds, nodeName string, namespaces []string, timeout time.Duration, startedAt time.Time,
	devices []v1alpha1.EntitySelector, podFilters ...PodFilter) error {
	logger := klog.FromContext(ctx)

	drainTimeout := getNodeDrainTimeout(timeout, startedAt)

	timeoutDeadline := startedAt.Add(timeout)
	deleteDateTimeUTC := timeoutDeadline.UTC().Format(time.RFC3339)
	timeoutReached := drainTimeout <= 0

	evicted, remainingPods := checkIfPodsPresentInNamespaceAndNode(ctx, reader, kinds, namespaces, nodeName, devices,
		podFilters...)
	if evicted {
		logger.V(2).Info("All pods on node have been deleted", "node", nodeName)

		return nil
	}

	if len(remainingPods) == 0 {
		return fmt.Errorf("could not check every namespace on node %s", nodeName)
	}

	if timeoutReached {
		logger.V(2).Info("Timeout reached for node, force deleting remaining pods",
			"node", nodeName,
			"count", len(remainingPods))

		if err := forceDeletePods(ctx, clientset, remainingPods); err != nil {
			logger.Error(err, "Failed to force delete pods on node", "node", nodeName)

			return fmt.Errorf("failed to force delete pods on node %s: %w", nodeName, err)
		}

		logger.V(2).Info("Force deleted pods on node", "node", nodeName, "count", len(remainingPods))

		return nil
	}

	podNames := make([]string, 0, len(remainingPods))
	for _, pod := range remainingPods {
		podNames = append(podNames, pod.Name)
	}

	sort.Strings(podNames)

	logger.V(2).Info("Still waiting for pods to finish",
		"pods", podNames,
		"namespaces", namespaces,
		"node", nodeName,
		"timeout", drainTimeout,
		"forceDeleteAt", deleteDateTimeUTC)

	return nil
}

// getNodeDrainTimeout returns the time that is left until timeout after startedAt.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getNodeDrainTimeout
func getNodeDrainTimeout(timeout time.Duration, startedAt time.Time) time.Duration {
	elapsed := time.Since(startedAt)

	return timeout - elapsed
}

// forceDeletePods deletes the pods with no grace period and the preconditions of each observation.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.forceDeletePods
func forceDeletePods(ctx context.Context, clientset kubernetes.Interface, pods []*v1.Pod) error {
	logger := klog.FromContext(ctx)
	gracePeriod := int64(0)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(p *v1.Pod) {
			defer wg.Done()

			err := clientset.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{
				GracePeriodSeconds: &gracePeriod,
				Preconditions:      podDeletionPreconditions(p),
			})
			if err != nil {
				if !apierrors.IsNotFound(err) {
					logger.Error(err, "Failed to force delete pod in namespace",
						"pod", p.Name,
						"namespace", p.Namespace)
					mu.Lock()

					errs = append(errs, fmt.Errorf("pod %s/%s: %w", p.Namespace, p.Name, err))

					mu.Unlock()
				}
			} else {
				forceDeletions.WithLabelValues(p.Namespace).Inc()
				logger.V(2).Info("Force deleted pod in namespace",
					"pod", p.Name,
					"namespace", p.Namespace)
			}
		}(pod)
	}

	wg.Wait()

	return errors.Join(errs...)
}

// podDeletionPreconditions returns the UID and the resourceVersion of the observed pod as deletion preconditions.
// NVSentinel: node-drainer/pkg/informers/informers.go: podDeletionPreconditions
func podDeletionPreconditions(pod *v1.Pod) *metav1.Preconditions {
	preconditions := &metav1.Preconditions{}
	if pod.UID != "" {
		preconditions.UID = new(pod.UID)
	}

	if pod.ResourceVersion != "" {
		preconditions.ResourceVersion = new(pod.ResourceVersion)
	}

	return preconditions
}

// GetNamespacesMatchingPattern returns the namespaces of the pods of the node that match includePattern, a glob.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.GetNamespacesMatchingPattern
func GetNamespacesMatchingPattern(ctx context.Context, reader client.Reader,
	includePattern string, nodeName string) ([]string, error) {
	list := &v1.PodList{}
	if err := reader.List(ctx, list, client.MatchingFields{cache.NodeIndex: nodeName}); err != nil {
		return nil, fmt.Errorf("failed to get pods on node %s: %w", nodeName, err)
	}

	namespaceSet, err := extractNamespacesFromPods(ctx, list.Items, includePattern)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to extract namespaces from pods")
		return nil, fmt.Errorf("failed to extract namespaces from pods: %w", err)
	}

	return convertSetToSlice(namespaceSet), nil
}

// extractNamespacesFromPods returns the set of the namespaces of pods that match includePattern.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.extractNamespacesFromPods
func extractNamespacesFromPods(ctx context.Context, pods []v1.Pod,
	includePattern string) (map[string]struct{}, error) {
	namespaceSet := make(map[string]struct{})

	for idx := range pods {
		pod := &pods[idx]

		shouldIncludeNamespace, err := shouldIncludeNamespace(pod.Namespace, includePattern)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to check if namespace should be included",
				"namespace", pod.Namespace)

			return nil, fmt.Errorf("failed to check if namespace %s should be included: %w", pod.Namespace, err)
		}

		if shouldIncludeNamespace {
			namespaceSet[pod.Namespace] = struct{}{}
		}
	}

	return namespaceSet, nil
}

// shouldIncludeNamespace reports whether the glob includePattern matches namespace.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.shouldIncludeNamespace
func shouldIncludeNamespace(namespace string, includePattern string) (bool, error) {
	includeMatches, err := filepath.Match(includePattern, namespace)
	if err != nil {
		return false, fmt.Errorf("failed to match include pattern: %w", err)
	}

	return includeMatches, nil
}

// convertSetToSlice returns the namespaces of namespaceSet in sorted order.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.convertSetToSlice
func convertSetToSlice(namespaceSet map[string]struct{}) []string {
	namespaceNames := make([]string, 0, len(namespaceSet))
	for namespace := range namespaceSet {
		namespaceNames = append(namespaceNames, namespace)
	}

	sort.Strings(namespaceNames)

	return namespaceNames
}

// checkIfPodsPresentInNamespaceAndNode returns the pods that stay, and true only when each read finds no selected pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.checkIfPodsPresentInNamespaceAndNode
func checkIfPodsPresentInNamespaceAndNode(ctx context.Context, reader client.Reader, kinds devices.Kinds,
	namespaces []string, nodeName string, devices []v1alpha1.EntitySelector,
	podFilters ...PodFilter) (bool, []*v1.Pod) {
	allEvicted := true

	var remainingPods []*v1.Pod

	for _, namespace := range namespaces {
		pods, err := FindEvictablePodsInNamespaceAndNode(ctx, reader, kinds, namespace, nodeName, devices,
			podFilters...)
		if err != nil {
			klog.FromContext(ctx).Error(err, "Failed to check namespace on node",
				"namespace", namespace,
				"node", nodeName)

			allEvicted = false

			continue
		}

		if len(pods) > 0 {
			remainingPods = append(remainingPods, pods...)
			allEvicted = false
		}
	}

	return allEvicted, remainingPods
}

// CheckIfObservedPodsAreEvictedInImmediateMode reports whether the pods are gone, and force-deletes them when overdue.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func CheckIfObservedPodsAreEvictedInImmediateMode(ctx context.Context, reader client.Reader,
	clientset kubernetes.Interface, kinds devices.Kinds, namespaces []string, nodeName string, timeout time.Duration,
	remainingPods []*v1.Pod, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) bool {
	logger := klog.FromContext(ctx)

	if len(remainingPods) == 0 {
		return true
	}

	now := time.Now()
	shouldForceDelete := false

	for _, pod := range remainingPods {
		if pod.DeletionTimestamp != nil {
			gracePeriod := 30 * time.Second
			if pod.Spec.TerminationGracePeriodSeconds != nil {
				gracePeriod = time.Duration(*pod.Spec.TerminationGracePeriodSeconds) * time.Second
			}

			deletionDeadline := pod.DeletionTimestamp.Add(gracePeriod).Add(timeout)
			if now.After(deletionDeadline) {
				shouldForceDelete = true
				break
			}
		}
	}

	if shouldForceDelete {
		logger.V(2).Info("Pods on node exceeded timeout, attempting force deletion", "node", nodeName)

		err := forceDeletePods(ctx, clientset, remainingPods)
		if err != nil {
			logger.Error(err, "Failed to force delete pods on node", "node", nodeName)

			return false
		}

		allEvicted, _ := checkIfPodsPresentInNamespaceAndNode(ctx, reader, kinds, namespaces, nodeName, devices,
			podFilters...)
		if allEvicted {
			logger.V(2).Info("All pods evicted after force deletion on node", "node", nodeName)
		}

		return allEvicted
	}

	remainingPodNames := make([]string, 0, len(remainingPods))
	for _, pod := range remainingPods {
		remainingPodNames = append(remainingPodNames, fmt.Sprintf("%s/%s", pod.Namespace, pod.Name))
	}

	logger.V(2).Info("Pods still present on node, will retry",
		"node", nodeName,
		"pods", remainingPodNames)

	return false
}
