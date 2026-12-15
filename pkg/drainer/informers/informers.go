// Package informers reads the Pods, the Nodes and the ResourceClaims of the
// drain stage from the informer cache of the manager, and evicts and deletes
// pods. It is the informers package of the node-drainer of NVSentinel, on the
// cache of controller-runtime: the transforms keep the same fields, and a field
// index replaces the indexes of the pod informer. A partial drain, of the
// devices of an Incident, selects only the pods that use the devices (see
// partial.go).
package informers

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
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
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// NodeIndex is the field index of the pods by the name of their node.
const NodeIndex = "spec.nodeName"

// notReadyTimeout is how long a pod is not ready before a drain of the whole node stops waiting for it. NVSentinel
// configures it with notReadyTimeoutMinutes, which defaults to 5.
const notReadyTimeout = 5 * time.Minute

type Informers struct {
	cache         client.Reader
	nodeTransform cache.TransformFunc
	eventRecorder recorder.EventRecorder
	clientset     kubernetes.Interface
	// kinds are the device kinds of the pod device mapper, which a partial drain reads.
	kinds devices.Kinds
}

// PodFilter narrows an action to pods assigned to its drain mode.
type PodFilter func(*v1.Pod) bool

// NewInformers returns the Informers that read the pods, the nodes and the ResourceClaims from c, the cache of the
// manager, which keeps the nodes with the transform of nodeFields. It evicts and deletes the pods with clientset, and
// records the events of the nodes with eventRecorder. kinds are the device kinds of the pod device mapper.
func NewInformers(c client.Reader, clientset kubernetes.Interface, eventRecorder recorder.EventRecorder,
	nodeFields nodecache.Keys, kinds devices.Kinds) *Informers {
	return &Informers{
		cache:         c,
		nodeTransform: NodeTransform(nodeFields),
		eventRecorder: eventRecorder,
		clientset:     clientset,
		kinds:         kinds,
	}
}

// SetupIndexes adds the field index of the pods by node to the cache.
func SetupIndexes(ctx context.Context, indexer client.FieldIndexer) error {
	return indexer.IndexField(ctx, &v1.Pod{}, NodeIndex, func(obj client.Object) []string {
		pod, ok := obj.(*v1.Pod)
		if !ok || pod.Spec.NodeName == "" {
			return nil
		}

		return []string{pod.Spec.NodeName}
	})
}

// PodTransform keeps only identity for DaemonSet pods so they stay out of the node index, and retains drain fields
// and requested labels for other pods. podLabelKeys are the labels that the selectors of the pod policies read.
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

// drainEligiblePodCacheObject retains only fields used by pod indexes and drain decisions.
// Keep this contract in sync with the cached Pod reads in this package.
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

		// Pod drain policies match ownerKinds against the controller reference only.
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

// ResourceClaimTransform retains only the fields that drains read from a ResourceClaim.
func ResourceClaimTransform(obj any) (any, error) {
	claim, ok := obj.(*resourcev1.ResourceClaim)
	if !ok {
		return obj, nil
	}

	return drainResourceClaimCacheObject(claim), nil
}

// drainResourceClaimCacheObject retains the identity of a claim, the DeviceClasses of its requests, and the request
// and driver of each allocation result. Keep this contract in sync with the cached claim reads in this package
// (claimDeviceClasses, claimDrivers and unrecordedExtendedResource). Cached claims are pruned, so never update one.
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

// trimClaimAllocation keeps a nil allocation nil, because an allocated claim and a claim that is not allocated yet
// are read differently.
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

// NodeFieldsWithRules is the pruning set of the node cache: the fields that each Node rule expression reads.
func NodeFieldsWithRules(expressions []string) nodecache.Keys {
	fields := nodecache.NewPruningKeys()

	for _, expression := range expressions {
		fields.AddNodeExpression(expression)
	}

	return fields
}

// NodeTransform keeps the identity of the node, and the fields in nodeFields. Status is always dropped. Spec and the
// rest of metadata are kept only when a Node rule was added, because that is when a rule can read them. With no rules
// the cache keeps only the identity.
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

// cachedNodeObjectMeta returns the metadata of node without labels and
// annotations, which the caller prunes. With no Node rule it keeps only the
// identity. With a Node rule it keeps every other metadata field, such as
// generation and creationTimestamp, because a rule can read any of them.
// managedFields is large, so it is kept only when a rule reads it.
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
func cachedNodeSpec(node *v1.Node, nodeFields nodecache.Keys) v1.NodeSpec {
	if !nodeFields.HasNodeRule() {
		return v1.NodeSpec{}
	}

	return *node.Spec.DeepCopy()
}

// cachedNodeLabels keeps the named labels, or every label when a rule reads
// the label map as a whole.
func cachedNodeLabels(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if !nodeFields.PruneLabels() {
		return maps.Clone(in)
	}

	return withoutEmpty(nodeFields.RetainLabels(in, nil), nodeFields)
}

// cachedNodeAnnotations keeps the named annotations. A rule that reads the annotation map as a whole keeps every
// annotation.
func cachedNodeAnnotations(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if !nodeFields.PruneAnnotations() {
		return maps.Clone(in)
	}

	return withoutEmpty(nodeFields.RetainAnnotations(in, nil), nodeFields)
}

// withoutEmpty turns a pruned map with no entries into nil when no Node rule
// exists, which keeps the cache as it was before rules could widen it.
//
// With a Node rule, an empty map stays empty. celrule.NodeToUnstructured gives
// a rule an empty map only for a non-nil source map. For a nil map, a guard such
// as "scheduler" in node.metadata.labels fails with "no such key" instead of
// evaluating to false.
func withoutEmpty(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if len(in) > 0 || nodeFields.HasNodeRule() {
		return in
	}

	return nil
}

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

func isDaemonSetOwned(ownerReferences []metav1.OwnerReference) bool {
	for _, owner := range ownerReferences {
		if owner.Kind == "DaemonSet" {
			return true
		}
	}

	return false
}

// FindEvictablePodsInNamespaceAndNode returns cached pods that pass the drain eligibility and the supplied pod
// filters. All non-nil pod filters must match. devices are the devices of a partial drain: only the pods that use one
// of them are returned. nil is a drain of the whole node.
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

// matchesPodFilters accepts a pod when every non-nil filter accepts it.
func matchesPodFilters(pod *v1.Pod, filters []PodFilter) bool {
	for _, filter := range filters {
		if filter != nil && !filter(pod) {
			return false
		}
	}

	return true
}

func (i *Informers) filterEvictablePods(ctx context.Context, pods []*v1.Pod,
	devices []v1alpha1.EntitySelector) []*v1.Pod {
	logger := klog.FromContext(ctx)
	filteredPods := []*v1.Pod{}

	for _, pod := range pods {
		if i.isDaemonSetPod(ctx, pod) {
			continue
		}

		// Completed pods hold no devices and are never evicted or waited for. Evicted pods can
		// stay on a node by the hundred, and this runs on every scan, so keep it at debug level.
		if pod.Status.Phase == v1.PodSucceeded || pod.Status.Phase == v1.PodFailed {
			logger.V(5).Info("Ignoring completed pod during eviction check",
				"pod", pod.Name,
				"namespace", pod.Namespace,
				"node", pod.Spec.NodeName,
				"phase", pod.Status.Phase)

			continue
		}

		// Only skip draining for pods stuck terminating or not ready if we are executing a full drain.
		// There is no guarantee that a pod in either state does not still have a device handle that
		// would cause the reset of the device to fail.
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

func (i *Informers) isPodStuckInTerminating(ctx context.Context, pod *v1.Pod) bool {
	if pod.DeletionTimestamp == nil {
		return false
	}

	gracePeriod := 30
	if pod.Spec.TerminationGracePeriodSeconds != nil {
		gracePeriod = int(*pod.Spec.TerminationGracePeriodSeconds)
	}

	timeoutThreshold := pod.DeletionTimestamp.Add(time.Duration(gracePeriod) * time.Second)

	// If current time is beyond the timeout threshold, pod is considered stuck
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

func (i *Informers) isPodNotReady(ctx context.Context, pod *v1.Pod) bool {
	// Check if pod has any NotReady conditions
	for _, condition := range pod.Status.Conditions {
		if condition.Type == v1.PodReady && condition.Status == v1.ConditionFalse {
			// Additional check: if the pod has been in NotReady state for the configured time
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

// EvictAllPodsInImmediateMode requests eviction of eligible pods within the supplied filters.
// A nil error means the requests succeeded, not that the pods have finished terminating.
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

// sendEvictionRequestForPod sends an eviction with the observed pod's deletion preconditions. The eviction keeps the
// grace period of the pod. Missing pods are treated as already evicted; API conflicts are returned for a fresh
// observation.
func (i *Informers) sendEvictionRequestForPod(ctx context.Context, namespace string, pod *v1.Pod) error {
	eviction := &policyv1.Eviction{
		Name:      pod.Name,
		Namespace: namespace,
		DeleteOptions: &metav1.DeleteOptions{
			Preconditions: podDeletionPreconditions(pod),
		},
	}

	err := i.clientset.PolicyV1().Evictions(pod.Namespace).Evict(ctx, eviction)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}

		return fmt.Errorf("error evicting pod %s from namespace %s: %w", pod.Name, pod.Namespace, err)
	}

	return nil
}

// UpdateNodeEvent records a normal event for the named node.
func (i *Informers) UpdateNodeEvent(ctx context.Context, nodeName string, reason string, message string) error {
	node, err := i.GetNode(ctx, nodeName)
	if err != nil {
		return fmt.Errorf("error getting node from cache %s: %w", nodeName, err)
	}

	i.eventRecorder.Eventf(node, nil, v1.EventTypeNormal, reason, "Drain", "%s", message)

	return nil
}

// GetNode reads the node from the cache. A node missing from the cache gives a NotFound error.
func (i *Informers) GetNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node := &v1.Node{}
	if err := i.cache.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("error getting node %s from cache: %w", nodeName, err)
	}

	return node, nil
}

// GetLiveNode reads the node from the API server and keeps the same fields as the node cache.
// Use it for a decision that must see a write the cache can still miss, such as a label that
// the quarantine stage adds in the same update that quarantines the node.
func (i *Informers) GetLiveNode(ctx context.Context, nodeName string) (*v1.Node, error) {
	node, err := i.clientset.CoreV1().Nodes().Get(ctx, nodeName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get node %s: %w", nodeName, err)
	}

	trimmed, err := i.nodeTransform(node)
	if err != nil {
		return nil, fmt.Errorf("trim node %s: %w", nodeName, err)
	}

	trimmedNode, ok := trimmed.(*v1.Node)
	if !ok {
		return nil, fmt.Errorf("trim node %s: got %T, want *v1.Node", nodeName, trimmed)
	}

	return trimmedNode, nil
}

// DeletePodsAfterTimeout waits for selected pods until timeout after startedAt, the start of the drain,
// then requests force deletion. It returns an error until a later observation finds no pods.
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
		// A namespace could not be checked (already logged); requeue instead of force deleting nothing.
		return fmt.Errorf("could not check every namespace on node %s, requeuing", nodeName)
	}

	if timeoutReached {
		logger.V(2).Info("Timeout reached for node, force deleting remaining pods",
			"node", nodeName,
			"count", len(remainingPods))

		if err := i.forceDeletePods(ctx, remainingPods); err != nil {
			logger.Error(err, "Failed to force delete pods on node", "node", nodeName)

			return fmt.Errorf("failed to force delete pods on node %s: %w", nodeName, err)
		}

		// After force deleting, requeue to verify pods are gone
		return fmt.Errorf("force deleted %d pods, requeuing to verify deletion on node %s", len(remainingPods), nodeName)
	}

	podNames := make([]string, 0, len(remainingPods))
	for _, pod := range remainingPods {
		podNames = append(podNames, pod.Name)
	}

	sort.Strings(podNames)

	message := fmt.Sprintf(
		"Waiting for following pods to finish: %v in namespace: %v or they will be force deleted on: %s",
		podNames, namespaces, deleteDateTimeUTC,
	)

	reason := "WaitingBeforeForceDelete"

	if err := i.UpdateNodeEvent(ctx, nodeName, reason, message); err != nil {
		logger.Error(err, "Failed to update node event", "node", nodeName)
	}

	logger.V(2).Info("Still waiting for pods to finish",
		"pods", podNames,
		"namespaces", namespaces,
		"node", nodeName,
		"timeout", drainTimeout)

	return fmt.Errorf("waiting for %d pods to complete or timeout (%v remaining) on node %s",
		len(remainingPods), drainTimeout, nodeName)
}

func getNodeDrainTimeout(timeout time.Duration, startedAt time.Time) time.Duration {
	elapsed := time.Since(startedAt)

	return timeout - elapsed
}

// forceDeletePods requests deletion with zero grace and each observed pod's preconditions.
// It ignores missing pods and returns other API errors, including stale-observation conflicts.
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
				logger.V(2).Info("Force deleted pod in namespace",
					"pod", p.Name,
					"namespace", p.Namespace)
			}
		}(pod)
	}

	wg.Wait()

	return errors.Join(errs...)
}

// A pod can be relabelled or replaced between cache selection and deletion.
// Retry against a fresh observation instead of evicting a different policy's pod.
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

func (i *Informers) shouldIncludeNamespace(namespace string, includePattern string) (bool, error) {
	includeMatches, err := filepath.Match(includePattern, namespace)
	if err != nil {
		return false, fmt.Errorf("failed to match include pattern: %w", err)
	}

	return includeMatches, nil
}

func (i *Informers) convertSetToSlice(namespaceSet map[string]struct{}) []string {
	namespaceNames := make([]string, 0, len(namespaceSet))
	for namespace := range namespaceSet {
		namespaceNames = append(namespaceNames, namespace)
	}

	sort.Strings(namespaceNames)

	return namespaceNames
}

// checkIfPodsPresentInNamespaceAndNode returns whether all selected pods are gone and
// any remaining pods. A cache lookup error prevents reporting that all pods are gone.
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

// CheckIfObservedPodsAreEvictedInImmediateMode checks a previously listed immediate-mode scope,
// enforcing termination deadlines and refreshing the cache after any force deletion.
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

		// Delete using the observed UID and resource version. A relabelled or replaced
		// pod causes an API conflict, so this snapshot cannot delete its current state.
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
