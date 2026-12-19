// Package informers reads the pods, the nodes and the ResourceClaims of the
// drain stage from the cache of the manager. It also evicts and deletes pods.
// It ports the informers package of node-drainer to the cache of
// controller-runtime. The transforms keep the same fields, and a field index
// replaces the indexes of the pod informer. A partial drain selects only the
// pods that use the failed devices (see partial.go).
package informers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"

	v1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	resourcev1 "k8s.io/api/resource/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// NodeIndex is the field index of the pods by the name of their node.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndex
const NodeIndex = "spec.nodeName"

// notReadyTimeout is the time that a pod stays not ready before a drain of the whole node ignores it. NVSentinel
// configures it with notReadyTimeoutMinutes, which defaults to 5.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isPodNotReady
const notReadyTimeout = 5 * time.Minute

// Informers reads the objects of the drain stage from the cache, and evicts and deletes pods.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers
type Informers struct {
	cache     client.Reader
	clientset kubernetes.Interface
	// kinds are the device kinds of the pod device mapper, which a partial drain reads.
	kinds devices.Kinds
}

// PodFilter selects the pods of the drain mode of an action.
// NVSentinel: node-drainer/pkg/informers/informers.go: PodFilter
type PodFilter func(*v1.Pod) bool

// NewInformers returns the Informers on c, the cache of the manager, and on clientset. kinds are the device kinds of
// the pod device mapper.
// NVSentinel: node-drainer/pkg/informers/informers.go: NewInformers
func NewInformers(c client.Reader, clientset kubernetes.Interface, kinds devices.Kinds) *Informers {
	return &Informers{
		cache:     c,
		clientset: clientset,
		kinds:     kinds,
	}
}

// SetupIndexes adds the field index of the pods by node to the cache.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndexFunc
func SetupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &v1.Pod{}, NodeIndex, func(obj client.Object) []string {
		pod, ok := obj.(*v1.Pod)
		if !ok || pod.Spec.NodeName == "" {
			return nil
		}

		return []string{pod.Spec.NodeName}
	})
}

// PodTransform keeps only the identity of a DaemonSet pod, so that the pod stays out of the node index. For another
// pod, it keeps the fields that the drains read, and the labels in podLabelKeys. Unlike NVSentinel, it does not
// exclude the pods of the system namespaces.
// NVSentinel: node-drainer/pkg/informers/informers.go: excludedPodTransform
func PodTransform(podLabelKeys ...string) cache.TransformFunc {
	return func(obj any) (any, error) {
		pod, ok := obj.(*v1.Pod)
		if !ok {
			return obj, nil
		}

		if !isDaemonSetOwned(pod.OwnerReferences) {
			return drainEligiblePodCacheObject(pod, podLabelKeys...), nil
		}

		return &v1.Pod{
			ObjectMeta: identityObjectMeta(
				pod.Name,
				pod.Namespace,
				pod.UID,
				pod.ResourceVersion,
				nil,
			),
		}, nil
	}
}

// drainEligiblePodCacheObject keeps only the fields that the pod index and the drains read. Keep it in sync with the
// reads of cached pods in this package.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainEligiblePodCacheObject
func drainEligiblePodCacheObject(pod *v1.Pod, podLabelKeys ...string) *v1.Pod {
	var podLabels map[string]string

	for _, key := range podLabelKeys {
		if value, exists := pod.Labels[key]; exists {
			if podLabels == nil {
				podLabels = make(map[string]string)
			}

			podLabels[key] = value
		}
	}

	ownerReferences := make([]metav1.OwnerReference, len(pod.OwnerReferences))
	for idx, owner := range pod.OwnerReferences {
		ownerReferences[idx] = metav1.OwnerReference{Kind: owner.Kind}

		// The pod policies match ownerKinds only against the controller reference.
		if owner.Controller != nil {
			ownerReferences[idx].Controller = new(*owner.Controller)
		}
	}

	var annotations map[string]string
	if podDevices, exists := pod.Annotations[devices.PodDeviceAnnotationName]; exists {
		annotations = map[string]string{devices.PodDeviceAnnotationName: podDevices}
	}

	var deletionTimestamp *metav1.Time
	if pod.DeletionTimestamp != nil {
		deletionTimestamp = pod.DeletionTimestamp.DeepCopy()
	}

	var terminationGracePeriodSeconds *int64
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		terminationGracePeriodSeconds = new(*pod.Spec.TerminationGracePeriodSeconds)
	}

	return &v1.Pod{
		TypeMeta:          pod.TypeMeta,
		Name:              pod.Name,
		Namespace:         pod.Namespace,
		UID:               pod.UID,
		ResourceVersion:   pod.ResourceVersion,
		Labels:            podLabels,
		Annotations:       annotations,
		OwnerReferences:   ownerReferences,
		DeletionTimestamp: deletionTimestamp,
		Spec: v1.PodSpec{
			NodeName:                      pod.Spec.NodeName,
			TerminationGracePeriodSeconds: terminationGracePeriodSeconds,
			Containers:                    trimContainers(pod.Spec.Containers),
			InitContainers:                trimContainers(pod.Spec.InitContainers),
			ResourceClaims:                pod.Spec.ResourceClaims,
		},
		Status: v1.PodStatus{
			Phase:                       pod.Status.Phase,
			Conditions:                  trimPodReadyConditions(pod.Status.Conditions),
			ResourceClaimStatuses:       pod.Status.ResourceClaimStatuses,
			ExtendedResourceClaimStatus: pod.Status.ExtendedResourceClaimStatus,
		},
	}
}

// ResourceClaimTransform keeps only the fields of a ResourceClaim that the drains read.
// NVSentinel: node-drainer/pkg/informers/informers.go: resourceClaimTransform
func ResourceClaimTransform(obj any) (any, error) {
	claim, ok := obj.(*resourcev1.ResourceClaim)
	if !ok {
		return obj, nil
	}

	return drainResourceClaimCacheObject(claim), nil
}

// drainResourceClaimCacheObject keeps the identity of a claim, the DeviceClasses of its requests, and the request and
// the driver of each allocation result. Keep it in sync with the reads of cached claims in claimDeviceClasses,
// claimDrivers and unrecordedExtendedResource. A cached claim is not complete, so never update one.
// NVSentinel: node-drainer/pkg/informers/informers.go: drainResourceClaimCacheObject
func drainResourceClaimCacheObject(claim *resourcev1.ResourceClaim) *resourcev1.ResourceClaim {
	return &resourcev1.ResourceClaim{
		TypeMeta: claim.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            claim.Name,
			Namespace:       claim.Namespace,
			UID:             claim.UID,
			ResourceVersion: claim.ResourceVersion,
		},
		Spec: resourcev1.ResourceClaimSpec{Devices: resourcev1.DeviceClaim{
			Requests: trimClaimRequests(claim.Spec.Devices.Requests),
		}},
		Status: resourcev1.ResourceClaimStatus{Allocation: trimClaimAllocation(claim.Status.Allocation)},
	}
}

// NVSentinel: node-drainer/pkg/informers/informers.go: trimClaimRequests
func trimClaimRequests(requests []resourcev1.DeviceRequest) []resourcev1.DeviceRequest {
	cached := make([]resourcev1.DeviceRequest, len(requests))

	for idx, request := range requests {
		if request.Exactly != nil {
			cached[idx].Exactly = &resourcev1.ExactDeviceRequest{DeviceClassName: request.Exactly.DeviceClassName}
		}

		if len(request.FirstAvailable) > 0 {
			cached[idx].FirstAvailable = make([]resourcev1.DeviceSubRequest, len(request.FirstAvailable))
			for subIdx, subRequest := range request.FirstAvailable {
				cached[idx].FirstAvailable[subIdx].DeviceClassName = subRequest.DeviceClassName
			}
		}
	}

	return cached
}

// trimClaimAllocation keeps the request and the driver of each result. It keeps a nil allocation nil, because
// claimDrivers and unrecordedExtendedResource read a claim with no allocation in a different way.
// NVSentinel: node-drainer/pkg/informers/informers.go: trimClaimAllocation
func trimClaimAllocation(allocation *resourcev1.AllocationResult) *resourcev1.AllocationResult {
	if allocation == nil {
		return nil
	}

	results := make([]resourcev1.DeviceRequestAllocationResult, len(allocation.Devices.Results))
	for idx, result := range allocation.Devices.Results {
		results[idx].Request = result.Request
		results[idx].Driver = result.Driver
	}

	return &resourcev1.AllocationResult{Devices: resourcev1.DeviceAllocationResult{Results: results}}
}

// NVSentinel: node-drainer/pkg/informers/informers.go: trimContainers
func trimContainers(containers []v1.Container) []v1.Container {
	cached := make([]v1.Container, len(containers))
	for idx, container := range containers {
		limits := make(v1.ResourceList, len(container.Resources.Limits))
		for resourceName, quantity := range container.Resources.Limits {
			limits[resourceName] = quantity.DeepCopy()
		}

		// The name links a container to its entry in status.extendedResourceClaimStatus.
		cached[idx].Name = container.Name
		cached[idx].Resources.Limits = limits
	}

	return cached
}

// NVSentinel: node-drainer/pkg/informers/informers.go: trimPodReadyConditions
func trimPodReadyConditions(conditions []v1.PodCondition) []v1.PodCondition {
	var cached []v1.PodCondition

	for _, condition := range conditions {
		if condition.Type != v1.PodReady {
			continue
		}

		cached = append(cached, v1.PodCondition{
			Type:               condition.Type,
			Status:             condition.Status,
			LastTransitionTime: condition.LastTransitionTime,
		})
	}

	return cached
}

// NodeFieldsWithRules returns the Node fields that the Node rule expressions read. The node cache keeps only these
// fields.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeFieldsWithRules
func NodeFieldsWithRules(expressions []string) nodecache.Keys {
	fields := nodecache.NewPruningKeys()

	for _, expression := range expressions {
		fields.AddNodeExpression(expression)
	}

	return fields
}

// NodeTransform keeps the identity of the node and the fields in nodeFields. It always drops the status. It keeps the
// spec and the other metadata only when a Node rule exists, because only a rule can read them.
// NVSentinel: node-drainer/pkg/informers/informers.go: nodeTransform
func NodeTransform(nodeFields nodecache.Keys) cache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*v1.Node)
		if !ok {
			return obj, nil
		}

		objectMeta := cachedNodeObjectMeta(node, nodeFields)
		objectMeta.Labels = cachedNodeLabels(node.Labels, nodeFields)
		objectMeta.Annotations = cachedNodeAnnotations(node.Annotations, nodeFields)

		return &v1.Node{
			ObjectMeta: objectMeta,
			Spec:       cachedNodeSpec(node, nodeFields),
		}, nil
	}
}

// cachedNodeObjectMeta returns the metadata of node with no labels and no annotations: the caller prunes them. With
// no Node rule, it keeps only the identity. With a Node rule, it keeps every other metadata field, such as
// generation, because a rule can read any of them. It keeps the large managedFields only when a rule reads it.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeObjectMeta
func cachedNodeObjectMeta(node *v1.Node, nodeFields nodecache.Keys) metav1.ObjectMeta {
	if !nodeFields.HasNodeRule() {
		return identityObjectMeta(node.Name, "", node.UID, node.ResourceVersion, nil)
	}

	objectMeta := node.ObjectMeta
	objectMeta.Labels = nil
	objectMeta.Annotations = nil

	if nodeFields.PruneManagedFields() {
		objectMeta.ManagedFields = nil
	}

	return *objectMeta.DeepCopy()
}

// cachedNodeSpec keeps spec when a Node rule can read it, and drops it otherwise.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeSpec
func cachedNodeSpec(node *v1.Node, nodeFields nodecache.Keys) v1.NodeSpec {
	if !nodeFields.HasNodeRule() {
		return v1.NodeSpec{}
	}

	return *node.Spec.DeepCopy()
}

// cachedNodeLabels keeps the named labels, or every label when a rule reads the label map as a whole.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeLabels
func cachedNodeLabels(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if !nodeFields.PruneLabels() {
		return maps.Clone(in)
	}

	return withoutEmpty(nodeFields.RetainLabels(in, nil), nodeFields)
}

// cachedNodeAnnotations keeps the named annotations, or every annotation when a rule reads the annotation map as a
// whole.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeAnnotations
func cachedNodeAnnotations(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if !nodeFields.PruneAnnotations() {
		return maps.Clone(in)
	}

	return withoutEmpty(nodeFields.RetainAnnotations(in, nil), nodeFields)
}

// withoutEmpty returns in, or nil for an empty map when no Node rule exists. With a Node rule, an empty map stays
// empty: celrule.NodeToUnstructured gives a rule an empty map only for a non-nil map. For a nil map, a guard such as
// `"scheduler" in node.metadata.labels` fails with "no such key", and does not give false.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func withoutEmpty(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if len(in) > 0 || nodeFields.HasNodeRule() {
		return in
	}

	return nil
}

// NVSentinel: node-drainer/pkg/informers/informers.go: identityObjectMeta
func identityObjectMeta(name, namespace string, uid types.UID, resourceVersion string,
	annotations map[string]string) metav1.ObjectMeta {
	return metav1.ObjectMeta{
		Name:            name,
		Namespace:       namespace,
		UID:             uid,
		ResourceVersion: resourceVersion,
		Annotations:     annotations,
	}
}

// NVSentinel: node-drainer/pkg/informers/informers.go: isDaemonSetOwned
func isDaemonSetOwned(ownerReferences []metav1.OwnerReference) bool {
	for _, owner := range ownerReferences {
		if owner.Kind == "DaemonSet" {
			return true
		}
	}

	return false
}

// FindEvictablePodsInNamespaceAndNode returns the cached pods of the node in namespace that the drain can move, and
// that every non-nil filter in podFilters selects. devices are the devices of a partial drain: it returns only the
// pods that use one of them. nil devices is a drain of the whole node.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.FindEvictablePodsInNamespaceAndNode
func (i *Informers) FindEvictablePodsInNamespaceAndNode(ctx context.Context, namespace, nodeName string,
	devices []v1alpha1.EntitySelector, podFilters ...PodFilter) ([]*v1.Pod, error) {
	list := &v1.PodList{}
	if err := i.cache.List(ctx, list, client.InNamespace(namespace),
		client.MatchingFields{NodeIndex: nodeName}); err != nil {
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

	pods = i.filterEvictablePods(ctx, pods, devices)

	pods, err := i.filterPodsUsingDevices(ctx, pods, devices, nodeName)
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

// filterEvictablePods drops the pods that the drain does not move or wait for: the DaemonSet pods, the completed
// pods, and, in a full drain, the pods that are stuck in termination or not ready.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.filterEvictablePods
func (i *Informers) filterEvictablePods(ctx context.Context, pods []*v1.Pod,
	devices []v1alpha1.EntitySelector) []*v1.Pod {
	logger := klog.FromContext(ctx)
	filteredPods := []*v1.Pod{}

	for _, pod := range pods {
		if i.isDaemonSetPod(ctx, pod) {
			continue
		}

		// A completed pod holds no device. Evicted pods can stay on a node by the hundred, and this check runs in each
		// scan, so the log uses the debug level.
		if pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
			logger.V(5).Info("Ignoring completed pod during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName,
				"phase", pod.Status.Phase)

			continue
		}

		// In a partial drain, a pod that is stuck in termination or not ready can still hold a device handle. Then the
		// reset of the device fails.
		if len(devices) == 0 && (i.isPodStuckInTerminating(ctx, pod) || i.isPodNotReady(ctx, pod)) {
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

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.isDaemonSetPod
func (i *Informers) isDaemonSetPod(ctx context.Context, pod *v1.Pod) bool {
	if isDaemonSetOwned(pod.OwnerReferences) {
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
func (i *Informers) isPodStuckInTerminating(ctx context.Context, pod *v1.Pod) bool {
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
func (i *Informers) isPodNotReady(ctx context.Context, pod *v1.Pod) bool {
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

// EvictAllPodsInImmediateMode requests the eviction of the pods that FindEvictablePodsInNamespaceAndNode returns. A
// nil error means that the requests succeeded, not that the pods are gone.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.EvictAllPodsInImmediateMode
func (i *Informers) EvictAllPodsInImmediateMode(ctx context.Context,
	namespace, nodeName string, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) error {
	logger := klog.FromContext(ctx)

	pods, err := i.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, devices, podFilters...)
	if err != nil {
		logger.Error(err, "Failed to find evictable pods in namespace on node",
			"namespace", namespace,
			"node", nodeName)

		return fmt.Errorf("failed to find evictable pods in namespace %s on node %s: %w", namespace, nodeName, err)
	}

	// A pod in termination has its eviction already. The completion check still waits for it.
	pods = slices.DeleteFunc(pods, func(pod *v1.Pod) bool { return pod.DeletionTimestamp != nil })
	if len(pods) == 0 {
		return nil
	}

	err = i.evictPodsInNamespaceAndNode(ctx, namespace, pods)
	if err != nil {
		logger.Error(err, "Failed to evict pods in namespace on node",
			"namespace", namespace,
			"node", nodeName)

		return fmt.Errorf("failed to evict pods in namespace %s on node %s: %w", namespace, nodeName, err)
	}

	return nil
}

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.evictPodsInNamespaceAndNode
func (i *Informers) evictPodsInNamespaceAndNode(ctx context.Context, namespace string, pods []*v1.Pod) error {
	logger := klog.FromContext(ctx)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(ctx context.Context, pod *v1.Pod) {
			defer wg.Done()

			err := i.sendEvictionRequestForPod(ctx, namespace, pod)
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

// sendEvictionRequestForPod sends an eviction with the deletion preconditions of the observed pod. The eviction keeps
// the grace period of the pod. It returns nil for a pod that is gone. It returns a conflict for a stale observation,
// so that the next pass reads the pod again.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.sendEvictionRequestForPod
func (i *Informers) sendEvictionRequestForPod(ctx context.Context, namespace string, pod *v1.Pod) error {
	eviction := &policyv1.Eviction{
		Name:      pod.Name,
		Namespace: namespace,
		DeleteOptions: &metav1.DeleteOptions{
			Preconditions: podDeletionPreconditions(pod),
		},
	}

	err := i.clientset.PolicyV1().Evictions(pod.Namespace).Evict(ctx, eviction)
	evictions.WithLabelValues(evictionResult(err)).Inc()

	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("error evicting pod %s from namespace %s: %w", pod.Name, pod.Namespace, err)
	}

	return nil
}

// GetNode reads the Node from the cache. It returns a NotFound error when the cache does not have the Node.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.GetNode
func (i *Informers) GetNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node := &v1.Node{}
	if err := i.cache.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("error getting node %s from cache: %w", nodeName, err)
	}

	return node, nil
}

// DeletePodsAfterTimeout waits for the selected pods until timeout after startedAt, the start of the drain. Then it
// force-deletes them. It does not wait in the call: before the timeout, it returns nil, and the caller asks for a
// requeue at the timeout. It returns an error only for a read or a deletion that failed.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.DeletePodsAfterTimeout
func (i *Informers) DeletePodsAfterTimeout(ctx context.Context, nodeName string, namespaces []string,
	timeout time.Duration, startedAt time.Time, devices []v1alpha1.EntitySelector, podFilters ...PodFilter) error {
	logger := klog.FromContext(ctx)

	drainTimeout := getNodeDrainTimeout(timeout, startedAt)

	timeoutDeadline := startedAt.Add(timeout)
	deleteDateTimeUTC := timeoutDeadline.UTC().Format(time.RFC3339)
	timeoutReached := drainTimeout <= 0

	evicted, remainingPods := i.checkIfPodsPresentInNamespaceAndNode(ctx, namespaces, nodeName, devices,
		podFilters...)
	if evicted {
		logger.V(2).Info("All pods on node have been deleted", "node", nodeName)

		return nil
	}

	if len(remainingPods) == 0 {
		// A namespace read failed, and the log has the error. Do not force-delete an empty list.
		return fmt.Errorf("could not check every namespace on node %s", nodeName)
	}

	if timeoutReached {
		logger.V(2).Info("Timeout reached for node, force deleting remaining pods",
			"node", nodeName,
			"count", len(remainingPods))

		if err := i.forceDeletePods(ctx, remainingPods); err != nil {
			logger.Error(err, "Failed to force delete pods on node", "node", nodeName)

			return fmt.Errorf("failed to force delete pods on node %s: %w", nodeName, err)
		}

		// The deletions of the pods queue the next pass, which checks that the pods are gone.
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

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.getNodeDrainTimeout
func getNodeDrainTimeout(timeout time.Duration, startedAt time.Time) time.Duration {
	elapsed := time.Since(startedAt)

	return timeout - elapsed
}

// forceDeletePods deletes the pods with a grace period of zero and the preconditions of each observed pod. It ignores
// a pod that is gone. It returns the other API errors, also the conflicts of a stale observation.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.forceDeletePods
func (i *Informers) forceDeletePods(ctx context.Context, pods []*v1.Pod) error {
	logger := klog.FromContext(ctx)
	gracePeriod := int64(0)

	var wg sync.WaitGroup

	var mu sync.Mutex

	var errs []error

	for _, pod := range pods {
		wg.Add(1)

		go func(p *v1.Pod) {
			defer wg.Done()

			err := i.clientset.CoreV1().Pods(p.Namespace).Delete(ctx, p.Name, metav1.DeleteOptions{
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

// podDeletionPreconditions returns the deletion preconditions of the observed pod. A pod can get new labels, or a
// replacement, after the cache read. Then the preconditions refuse the action, so the drain never acts on the pod of
// another policy.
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
func (i *Informers) GetNamespacesMatchingPattern(ctx context.Context,
	includePattern string, nodeName string) ([]string, error) {
	list := &v1.PodList{}
	if err := i.cache.List(ctx, list, client.MatchingFields{NodeIndex: nodeName}); err != nil {
		return nil, fmt.Errorf("failed to get pods on node %s: %w", nodeName, err)
	}

	namespaceSet, err := i.extractNamespacesFromPods(ctx, list.Items, includePattern)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to extract namespaces from pods")
		return nil, fmt.Errorf("failed to extract namespaces from pods: %w", err)
	}

	return i.convertSetToSlice(namespaceSet), nil
}

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.extractNamespacesFromPods
func (i *Informers) extractNamespacesFromPods(ctx context.Context, pods []v1.Pod,
	includePattern string) (map[string]struct{}, error) {
	namespaceSet := make(map[string]struct{})

	for idx := range pods {
		pod := &pods[idx]

		shouldIncludeNamespace, err := i.shouldIncludeNamespace(pod.Namespace, includePattern)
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

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.shouldIncludeNamespace
func (i *Informers) shouldIncludeNamespace(namespace string, includePattern string) (bool, error) {
	includeMatches, err := filepath.Match(includePattern, namespace)
	if err != nil {
		return false, fmt.Errorf("failed to match include pattern: %w", err)
	}

	return includeMatches, nil
}

// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.convertSetToSlice
func (i *Informers) convertSetToSlice(namespaceSet map[string]struct{}) []string {
	namespaceNames := make([]string, 0, len(namespaceSet))
	for namespace := range namespaceSet {
		namespaceNames = append(namespaceNames, namespace)
	}

	sort.Strings(namespaceNames)

	return namespaceNames
}

// checkIfPodsPresentInNamespaceAndNode reports whether all the selected pods are gone, and returns the pods that stay.
// After a failed cache read, it never reports that all the pods are gone.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.checkIfPodsPresentInNamespaceAndNode
func (i *Informers) checkIfPodsPresentInNamespaceAndNode(ctx context.Context, namespaces []string, nodeName string,
	devices []v1alpha1.EntitySelector, podFilters ...PodFilter) (bool, []*v1.Pod) {
	allEvicted := true

	var remainingPods []*v1.Pod

	for _, namespace := range namespaces {
		pods, err := i.FindEvictablePodsInNamespaceAndNode(ctx, namespace, nodeName, devices, podFilters...)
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

// CheckIfObservedPodsAreEvictedInImmediateMode reports whether the observed pods of the mode Evict are gone. When a
// pod stays longer than its grace period and timeout after its deletion, it force-deletes the observed pods. Then it
// reads the pods again.
// NVSentinel: node-drainer/pkg/informers/informers.go: Informers.CheckIfObservedPodsAreEvictedInImmediateMode
func (i *Informers) CheckIfObservedPodsAreEvictedInImmediateMode(ctx context.Context,
	namespaces []string, nodeName string, timeout time.Duration, remainingPods []*v1.Pod,
	devices []v1alpha1.EntitySelector, podFilters ...PodFilter) bool {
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

		// The preconditions protect a pod that changed after the read.
		err := i.forceDeletePods(ctx, remainingPods)
		if err != nil {
			logger.Error(err, "Failed to force delete pods on node", "node", nodeName)

			return false
		}

		allEvicted, _ := i.checkIfPodsPresentInNamespaceAndNode(ctx, namespaces, nodeName, devices, podFilters...)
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
