package app

import (
	"context"
	"fmt"
	"maps"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	toolscache "k8s.io/client-go/tools/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/informers"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle/gang"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeconditions"
	quarantinecontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/controller"
	remediationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/controller"
	revalidationcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// sharedCache says what the cache of the manager keeps: for each kind, the fields that the enabled controllers read.
type sharedCache struct {
	// enabled are the names of the controllers that run.
	enabled sets.Set[string]
	// quarantineNodeKeys are the Node fields that the rules of the quarantine controller read.
	quarantineNodeKeys nodecache.Keys
	// quarantineNodes keeps the labels and the annotations of the Nodes that the quarantine controller reads.
	quarantineNodes toolscache.TransformFunc
	// drainerNodes keeps the labels and the annotations of the Nodes that the drainer reads.
	drainerNodes toolscache.TransformFunc
	// drainerNodeKeys are the Node fields that the rules of the drainer read.
	drainerNodeKeys nodecache.Keys
	// drainerPods keeps the fields of the Pods that the drainer reads.
	drainerPods toolscache.TransformFunc
	// gangPods keeps the fields of the Pods that the gang reconciler reads.
	gangPods toolscache.TransformFunc
}

// newSharedCache returns the shared cache of the controllers.
func newSharedCache(controllers map[string]*Controller) sharedCache {
	s := sharedCache{enabled: sets.KeySet(controllers), gangPods: gang.TransformPod()}

	if c, ok := controllers[options.Quarantine]; ok {
		s.quarantineNodeKeys = *c.NodeKeys
		s.quarantineNodes = quarantinecontroller.NodeTransform(*c.NodeKeys)
	}

	if c, ok := controllers[options.Drainer]; ok {
		s.drainerNodeKeys = *c.NodeKeys
		s.drainerNodes = informers.NodeTransform(*c.NodeKeys)
		s.drainerPods = informers.PodTransform(c.PodLabelKeys...)
	}

	return s
}

// has reports whether the controller name runs.
func (s sharedCache) has(name string) bool {
	return s.enabled.Has(name)
}

// options returns the options of the shared cache: one transform for each kind that an enabled controller reads.
func (s sharedCache) options() cache.Options {
	byObject := map[client.Object]cache.ByObject{}

	if s.enabled.HasAny(options.Quarantine, options.Drainer, options.Remediation, options.Revalidation, options.TTL,
		options.NodeConditions) {
		byObject[&v1alpha1.Incident{}] = cache.ByObject{Transform: stage.TransformIncident(s.incident)}
	}

	if s.enabled.HasAny(options.Quarantine, options.Drainer, options.Lifecycle, options.TTL, options.NodeConditions) {
		byObject[&corev1.Node{}] = cache.ByObject{Transform: s.node}
	}

	if s.enabled.HasAny(options.Drainer, options.Lifecycle) {
		byObject[&corev1.Pod{}] = cache.ByObject{Transform: s.pod}
	}

	if s.enabled.HasAny(options.Revalidation, options.Lifecycle) {
		byObject[&v1alpha1.ValidationRequest{}] = cache.ByObject{Transform: s.validationRequest}
	}

	if s.has(options.Remediation) {
		byObject[&v1alpha1.RemediationRequest{}] = cache.ByObject{Transform: remediationcontroller.TransformRequest}
	}

	if s.has(options.Drainer) {
		byObject[&resourcev1.ResourceClaim{}] = cache.ByObject{Transform: informers.ResourceClaimTransform}
	}

	return cache.Options{DefaultTransform: cache.TransformStripManagedFields(), ByObject: byObject}
}

// incident keeps the fields of an Incident that the enabled controllers read.
func (s sharedCache) incident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)

	if s.enabled.HasAny(options.Quarantine, options.TTL) {
		kept.CreationTimestamp = incident.CreationTimestamp
	}

	kept.Finalizers = s.finalizers(incident.Finalizers)

	if s.has(options.TTL) {
		kept.Spec.NodeUID = incident.Spec.NodeUID
	}

	kept.Spec.Incidents = s.entries(incident.Spec.Incidents)
	s.keepSections(&kept.Status, &incident.Status)

	return kept
}

// finalizers returns the finalizers of the enabled controllers in finalizers.
func (s sharedCache) finalizers(finalizers []string) []string {
	var kept []string

	for _, finalizer := range finalizers {
		if (finalizer == v1alpha1.QuarantineFinalizer && s.has(options.Quarantine)) ||
			(finalizer == v1alpha1.NodeConditionsFinalizer && s.has(options.NodeConditions)) {
			kept = append(kept, finalizer)
		}
	}

	return kept
}

// entries returns the fields of the failures that the enabled controllers read: the rules of a stage read each field.
func (s sharedCache) entries(entries []v1alpha1.IncidentEntry) []v1alpha1.IncidentEntry {
	switch {
	case s.enabled.HasAny(options.Quarantine, options.Drainer, options.Remediation, options.Revalidation):
		return entries
	case s.enabled.HasAny(options.TTL, options.NodeConditions):
		return entryFields(entries)
	default:
		return nil
	}
}

// keepSections copies to kept the sections of status of the stages that run.
func (s sharedCache) keepSections(kept, status *v1alpha1.IncidentStatus) {
	if s.has(options.Quarantine) {
		kept.Quarantine = status.Quarantine
	}

	if s.has(options.Drainer) {
		kept.Drain = status.Drain
	}

	if s.has(options.Remediation) {
		kept.Remediation = status.Remediation
	}

	if s.has(options.Revalidation) {
		kept.Revalidation = status.Revalidation
	}
}

// entryFields keeps the fields of each failure that the TTL and the node condition controllers read.
func entryFields(entries []v1alpha1.IncidentEntry) []v1alpha1.IncidentEntry {
	kept := make([]v1alpha1.IncidentEntry, 0, len(entries))

	for _, entry := range entries {
		cached := v1alpha1.IncidentEntry{Type: entry.Type, Status: entry.Status, Message: entry.Message,
			LastTransitionTime: entry.LastTransitionTime}

		for _, impact := range entry.Impact {
			cachedImpact := v1alpha1.Impact{Selector: impact.Selector, Reasons: impact.Reasons}
			if len(impact.RecoveryLadder) > 0 {
				cachedImpact.RecoveryLadder = []v1alpha1.RecoveryStep{{Action: impact.RecoveryLadder[0].Action}}
			}

			cached.Impact = append(cached.Impact, cachedImpact)
		}

		kept = append(kept, cached)
	}

	return kept
}

// node keeps the fields of a Node that the enabled controllers read.
func (s sharedCache) node(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("expected a Node, got %T", obj)
	}

	kept := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node.Name, UID: node.UID,
		ResourceVersion: node.ResourceVersion}}
	if s.nodeRule() {
		kept.ObjectMeta = *node.ObjectMeta.DeepCopy()
	}

	if s.has(options.Lifecycle) {
		kept.CreationTimestamp = node.CreationTimestamp
		kept.Spec.Unschedulable = node.Spec.Unschedulable
	}

	if s.has(options.Quarantine) || (s.has(options.Drainer) && s.drainerNodeKeys.HasNodeRule()) {
		kept.Spec = *node.Spec.DeepCopy()
	}

	var err error
	if kept.Labels, kept.Annotations, err = s.nodeMaps(node); err != nil {
		return nil, err
	}

	kept.ManagedFields = s.nodeManagedFields(node)

	if s.has(options.NodeConditions) {
		conditions, err := nodeconditions.TransformNode(node)
		if err != nil {
			return nil, err
		}

		kept.Status.Conditions = conditions.(*corev1.Node).Status.Conditions
	}

	return kept, nil
}

// nodeRule reports whether a Node rule of the quarantine controller or of the drainer can read each metadata field.
func (s sharedCache) nodeRule() bool {
	return (s.has(options.Quarantine) && s.quarantineNodeKeys.HasNodeRule()) ||
		(s.has(options.Drainer) && s.drainerNodeKeys.HasNodeRule())
}

// nodeMaps returns the labels and the annotations of node that the quarantine controller or the drainer reads.
func (s sharedCache) nodeMaps(node *corev1.Node) (map[string]string, map[string]string, error) {
	var labels, annotations map[string]string

	for _, transform := range []toolscache.TransformFunc{s.quarantineNodes, s.drainerNodes} {
		if transform == nil {
			continue
		}

		kept, err := transform(node)
		if err != nil {
			return nil, nil, err
		}

		labels = union(labels, kept.(*corev1.Node).Labels)
		annotations = union(annotations, kept.(*corev1.Node).Annotations)
	}

	return labels, annotations, nil
}

// union returns the entries of a and b. It is nil only when both are nil, as a view tells a nil map from an empty one.
func union(a, b map[string]string) map[string]string {
	if b == nil {
		return a
	}

	if a == nil {
		return maps.Clone(b)
	}

	maps.Copy(a, b)

	return a
}

// nodeManagedFields returns the managed fields of node that the enabled controllers read.
func (s sharedCache) nodeManagedFields(node *corev1.Node) []metav1.ManagedFieldsEntry {
	if s.has(options.Drainer) && s.drainerNodeKeys.HasNodeRule() && !s.drainerNodeKeys.PruneManagedFields() {
		return node.DeepCopy().ManagedFields
	}

	var kept []metav1.ManagedFieldsEntry

	for _, entry := range node.ManagedFields {
		switch {
		case entry.Manager == quarantinecontroller.Name && s.has(options.Quarantine):
			kept = append(kept, *entry.DeepCopy())
		case entry.Manager == nodeconditions.Name && s.has(options.NodeConditions):
			kept = append(kept, metav1.ManagedFieldsEntry{Manager: entry.Manager, Operation: entry.Operation,
				APIVersion: entry.APIVersion, Subresource: entry.Subresource})
		}
	}

	return kept
}

// pod keeps the fields of a Pod that the drainer and the gang reconciler read.
func (s sharedCache) pod(obj any) (any, error) {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil, fmt.Errorf("expected a Pod, got %T", obj)
	}

	kept := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pod.Name, Namespace: pod.Namespace, UID: pod.UID,
		ResourceVersion: pod.ResourceVersion}}

	if s.has(options.Drainer) {
		drained, err := s.drainerPods(pod)
		if err != nil {
			return nil, err
		}

		kept = drained.(*corev1.Pod)
	}

	if !s.has(options.Lifecycle) {
		return kept, nil
	}

	shallow := *pod

	gangPod, err := s.gangPods(&shallow)
	if err != nil {
		return nil, err
	}

	if gangFields := gangPod.(*corev1.Pod); len(gangFields.Spec.Volumes) > 0 {
		kept.Spec.NodeName = gangFields.Spec.NodeName
		kept.Spec.Volumes = gangFields.Spec.Volumes
		kept.Spec.SchedulingGroup = gangFields.Spec.SchedulingGroup
		kept.Status.PodIP = gangFields.Status.PodIP

		if s.has(options.Drainer) && informers.IsDaemonSetOwned(pod.OwnerReferences) {
			kept.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet"}}
		}
	}

	return kept, nil
}

// validationRequest keeps the fields of a ValidationRequest that the revalidation and the lifecycle controllers read.
func (s sharedCache) validationRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	if !s.has(options.Lifecycle) {
		return revalidationcontroller.TransformRequest(request)
	}

	kept := *request
	kept.Labels = nil
	kept.Annotations = tracing.OnlyAnnotation(request.Annotations)
	kept.ManagedFields = nil

	if !s.has(options.Revalidation) {
		kept.OwnerReferences = nil
	}

	return &kept, nil
}

// viewCache reads the shared cache for one controller, and gives it only the fields of its view of each object.
type viewCache struct {
	cache.Cache

	// views are the transforms of the view, by the type of the object.
	views map[reflect.Type]toolscache.TransformFunc
}

// newViewCache returns the view of shared that the transforms of view give.
func newViewCache(shared cache.Cache, view cache.Options) *viewCache {
	views := map[reflect.Type]toolscache.TransformFunc{}

	for obj, byObject := range view.ByObject {
		if byObject.Transform != nil {
			views[reflect.TypeOf(obj)] = byObject.Transform
		}
	}

	return &viewCache{Cache: shared, views: views}
}

// Get reads the object of key from the shared cache into obj, with the fields of the view.
func (c *viewCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := c.Cache.Get(ctx, key, obj, opts...); err != nil {
		return err
	}

	return c.view(obj)
}

// List reads the objects of list from the shared cache, each with the fields of the view.
func (c *viewCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := c.Cache.List(ctx, list, opts...); err != nil {
		return err
	}

	return meta.EachListItem(list, func(item runtime.Object) error {
		obj, ok := item.(client.Object)
		if !ok {
			return nil
		}

		return c.view(obj)
	})
}

// view replaces obj with the fields that the view keeps of it.
func (c *viewCache) view(obj client.Object) error {
	transform, ok := c.views[reflect.TypeOf(obj)]
	if !ok {
		return nil
	}

	kept, err := transform(obj)
	if err != nil {
		return err
	}

	reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(kept).Elem())

	return nil
}
