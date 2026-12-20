package cache

import (
	"fmt"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// nodeConditionTypes are the types of failure of an Incident, which the node condition controller sets on a Node.
var nodeConditionTypes = []v1alpha1.IncidentType{
	v1alpha1.IncidentTypeDeviceFailed, v1alpha1.IncidentTypeDeviceDegraded,
	v1alpha1.IncidentTypeNodeFailed, v1alpha1.IncidentTypeNodeDegraded,
	v1alpha1.IncidentTypeNodeGroupFailed, v1alpha1.IncidentTypeNodeGroupDegraded,
}

// drainerNodeTransform keeps the identity of the node and the fields in nodeFields, and drops the status.
// NVSentinel: node-drainer/pkg/informers/informers.go: nodeTransform
func drainerNodeTransform(nodeFields nodecache.Keys) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return obj, nil
		}

		return drainerNode(node, nodeFields), nil
	}
}

// drainerNode returns the part of node that the Node rules of the drainer read.
// NVSentinel: node-drainer/pkg/informers/informers.go: nodeTransform
func drainerNode(node *corev1.Node, nodeFields nodecache.Keys) *corev1.Node {
	objectMeta := cachedNodeObjectMeta(node, nodeFields)
	objectMeta.Labels = cachedNodeLabels(node.Labels, nodeFields)
	objectMeta.Annotations = cachedNodeAnnotations(node.Annotations, nodeFields)

	return &corev1.Node{
		ObjectMeta: objectMeta,
		Spec:       cachedNodeSpec(node, nodeFields),
	}
}

// cachedNodeObjectMeta returns the Node metadata with no labels, annotations and managed fields, or only its identity.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeObjectMeta
func cachedNodeObjectMeta(node *corev1.Node, nodeFields nodecache.Keys) metav1.ObjectMeta {
	if !nodeFields.HasNodeRule() {
		return identityObjectMeta(node.Name, "", node.UID, node.ResourceVersion, nil)
	}

	objectMeta := node.ObjectMeta
	objectMeta.Labels = nil
	objectMeta.Annotations = nil
	objectMeta.ManagedFields = nil

	return *objectMeta.DeepCopy()
}

// cachedNodeSpec keeps spec when a Node rule can read it, and drops it otherwise.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeSpec
func cachedNodeSpec(node *corev1.Node, nodeFields nodecache.Keys) corev1.NodeSpec {
	if !nodeFields.HasNodeRule() {
		return corev1.NodeSpec{}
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

// cachedNodeAnnotations keeps the named annotations, or every annotation when a rule reads the map as a whole.
// NVSentinel: node-drainer/pkg/informers/informers.go: cachedNodeAnnotations
func cachedNodeAnnotations(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if !nodeFields.PruneAnnotations() {
		return maps.Clone(in)
	}

	return withoutEmpty(nodeFields.RetainAnnotations(in, nil), nodeFields)
}

// withoutEmpty returns in, or nil for an empty map when no Node rule exists.
// NVSentinel: node-drainer/pkg/informers/informers.go: withoutEmpty
func withoutEmpty(in map[string]string, nodeFields nodecache.Keys) map[string]string {
	if len(in) > 0 || nodeFields.HasNodeRule() {
		return in
	}

	return nil
}

// identityObjectMeta returns metadata with only the identity of an object and the annotations.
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

// quarantineNodeTransform returns the Node transform of the quarantine, which keeps the part of QuarantineNode.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func quarantineNodeTransform(keys nodecache.Keys) toolscache.TransformFunc {
	return func(obj any) (any, error) {
		node, ok := obj.(*corev1.Node)
		if !ok {
			return nil, fmt.Errorf("expected node object, got %T", obj)
		}

		return QuarantineNode(node, keys), nil
	}
}

// QuarantineNode returns the part of node that the quarantine reads, with the labels of extra, the keys of a record.
func QuarantineNode(node *corev1.Node, keys nodecache.Keys, extra ...string) *corev1.Node {
	objectMeta := metav1.ObjectMeta{Name: node.Name, UID: node.UID, ResourceVersion: node.ResourceVersion}
	if keys.HasNodeRule() {
		objectMeta = *node.ObjectMeta.DeepCopy()
		objectMeta.ManagedFields = nil
	}

	objectMeta.Labels = withoutEmpty(keys.RetainLabels(node.Labels, extra), keys)
	objectMeta.Annotations = withoutEmpty(keys.RetainAnnotations(node.Annotations, nil), keys)

	return &corev1.Node{ObjectMeta: objectMeta, Spec: node.Spec}
}

// lifecycleNode keeps only the name, the UID, the resourceVersion, the creation time and the cordon of a Node.
func lifecycleNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("expected node object, got %T", obj)
	}

	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{
			Name:              node.Name,
			UID:               node.UID,
			ResourceVersion:   node.ResourceVersion,
			CreationTimestamp: node.CreationTimestamp,
		},
		Spec: corev1.NodeSpec{Unschedulable: node.Spec.Unschedulable},
	}, nil
}

// ttlNode keeps the name, the UID and the resourceVersion of a Node, or of the metadata of a Node.
func ttlNode(obj any) (any, error) {
	switch node := obj.(type) {
	case *metav1.PartialObjectMetadata:
		return &metav1.PartialObjectMetadata{TypeMeta: node.TypeMeta, ObjectMeta: metav1.ObjectMeta{Name: node.Name,
			UID: node.UID, ResourceVersion: node.ResourceVersion}}, nil
	case *corev1.Node:
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node.Name, UID: node.UID,
			ResourceVersion: node.ResourceVersion}}, nil
	default:
		return nil, fmt.Errorf("expected a Node, got %T", obj)
	}
}

// nodeConditionsNode keeps only the identity of a Node and the conditions of the node condition controller.
// NVSentinel: fault-quarantine/pkg/nodecache/nodecache.go: Keys.Transform
func nodeConditionsNode(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return ctrlcache.TransformStripManagedFields()(obj)
	}

	kept := &corev1.Node{ObjectMeta: metav1.ObjectMeta{
		Name: node.Name, UID: node.UID, ResourceVersion: node.ResourceVersion,
	}}
	kept.Status.Conditions = nodeConditions(node.Status.Conditions)

	return kept, nil
}

// nodeConditions returns the conditions of the types of the node condition controller in conditions.
func nodeConditions(conditions []corev1.NodeCondition) []corev1.NodeCondition {
	var own []corev1.NodeCondition

	for _, condition := range conditions {
		if slices.Contains(nodeConditionTypes, v1alpha1.IncidentType(condition.Type)) {
			own = append(own, condition)
		}
	}

	return own
}
