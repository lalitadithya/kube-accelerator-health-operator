package podutil

import (
	"context"
	"errors"
	"fmt"
	"slices"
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
func FindEvictablePodsInNamespaceAndNode(ctx context.Context, reader client.Reader, kinds v1alpha1.DeviceKinds,
	namespace, nodeName string, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) ([]*v1.Pod, error) {
	list := &v1.PodList{}
	if err := reader.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{cache.NodeIndex: nodeName}); err != nil {
		return nil, fmt.Errorf("failed to get pods by index: %w", err)
	}

	pods := make([]*v1.Pod, 0, len(list.Items))

	for idx := range list.Items {
		pod := &list.Items[idx]
		if matchesPodFilters(pod, podFilters) {
			pods = append(pods, pod)
		}
	}

	pods = filterEvictablePods(ctx, pods, len(devices) == 0)

	pods, err := resourceclaimutil.FilterPodsUsingDevices(ctx, reader, kinds, pods, devices)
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

// filterEvictablePods drops the DaemonSet and Incident pods, ended pods, and in a full drain stuck or unready pods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterEvictablePods
func filterEvictablePods(ctx context.Context, pods []*v1.Pod, fullDrain bool) []*v1.Pod {
	logger := klog.FromContext(ctx)
	filteredPods := []*v1.Pod{}

	for _, pod := range pods {
		if isDaemonSetPod(ctx, pod) {
			continue
		}

		if cache.IsIncidentOwned(pod.OwnerReferences) {
			logger.V(5).Info("Ignoring a pod of the pipeline during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName)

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

		if fullDrain && (isPodStuckInTerminating(ctx, pod) || isPodNotReady(ctx, pod)) {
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

	timeoutThreshold := pod.DeletionTimestamp.Add(gracePeriod(pod))

	if time.Now().After(timeoutThreshold) {
		klog.FromContext(ctx).V(2).Info("Pod in namespace is stuck in terminating state",
			"pod", pod.Name,
			"namespace", pod.Namespace,
			"deletionTimestamp", pod.DeletionTimestamp,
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

// EvictAllPodsInImmediateMode requests the eviction of the pods that do not have a deletion time yet.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.EvictAllPodsInImmediateMode
func EvictAllPodsInImmediateMode(ctx context.Context, clientset kubernetes.Interface, pods []*v1.Pod) error {
	pods = slices.DeleteFunc(slices.Clone(pods), func(pod *v1.Pod) bool { return pod.DeletionTimestamp != nil })
	if len(pods) == 0 {
		return nil
	}

	if err := evictPods(ctx, clientset, pods); err != nil {
		return fmt.Errorf("failed to evict the pods: %w", err)
	}

	return nil
}

// evictPods sends the evictions of the pods at the same time, and joins their errors.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.evictPodsInNamespaceAndNode
func evictPods(ctx context.Context, clientset kubernetes.Interface, pods []*v1.Pod) error {
	logger := klog.FromContext(ctx)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(ctx context.Context, pod *v1.Pod) {
			defer wg.Done()

			if err := sendEvictionRequestForPod(ctx, clientset, pod); err != nil {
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

	return errors.Join(errs...)
}

// sendEvictionRequestForPod evicts the pod with the preconditions of the observation, and returns nil for a gone pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.sendEvictionRequestForPod
func sendEvictionRequestForPod(ctx context.Context, clientset kubernetes.Interface, pod *v1.Pod) error {
	eviction := &policyv1.Eviction{
		Name:      pod.Name,
		Namespace: pod.Namespace,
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

		return fmt.Errorf("failed to evict pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}

	return nil
}

// DeletePodsAfterTimeout force-deletes the pods when timeout after startedAt is over, and else logs them.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.DeletePodsAfterTimeout
func DeletePodsAfterTimeout(ctx context.Context, clientset kubernetes.Interface, pods []*v1.Pod,
	timeout time.Duration, startedAt time.Time) error {
	logger := klog.FromContext(ctx)

	drainTimeout := getNodeDrainTimeout(timeout, startedAt)
	if drainTimeout <= 0 {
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

// getNodeDrainTimeout returns the time that is left until timeout after startedAt.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getNodeDrainTimeout
func getNodeDrainTimeout(timeout time.Duration, startedAt time.Time) time.Duration {
	elapsed := time.Since(startedAt)

	return timeout - elapsed
}

// ForceDeletePods deletes the pods with no grace period and the preconditions of each observation.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.forceDeletePods
func ForceDeletePods(ctx context.Context, clientset kubernetes.Interface, pods []*v1.Pod) error {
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
					mu.Lock()

					errs = append(errs, fmt.Errorf("failed to delete pod %s/%s: %w", p.Namespace, p.Name, err))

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

// Namespaces returns the sorted namespaces of the cached pods of the node.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.GetNamespacesMatchingPattern
func Namespaces(ctx context.Context, reader client.Reader, nodeName string) ([]string, error) {
	list := &v1.PodList{}
	if err := reader.List(ctx, list, client.MatchingFields{cache.NodeIndex: nodeName}); err != nil {
		return nil, fmt.Errorf("failed to list the pods of node %s: %w", nodeName, err)
	}

	namespaces := make([]string, 0, len(list.Items))
	for i := range list.Items {
		namespaces = append(namespaces, list.Items[i].Namespace)
	}

	slices.Sort(namespaces)

	return slices.Compact(namespaces), nil
}
