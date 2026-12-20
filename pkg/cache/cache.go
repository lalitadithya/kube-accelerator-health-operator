package cache

import (
	"context"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	toolscache "k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/devices"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// NodeIndex is the field index of the pods by the name of their node. The index has no DaemonSet pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndex
const NodeIndex = "spec.nodeName"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// Options returns the options of the cache of the controller-manager, with the keys that the rules of policies read.
func Options(policies *pipelinepolicy.Policies) ctrlcache.Options {
	return options(QuarantineNodeKeys(policies), DrainerNodeKeys(policies), RemediationNodeKeys(policies),
		DrainerPodLabelKeys(policies))
}

// options returns the options of the cache: for each kind, the fields that any controller reads.
func options(quarantineKeys, drainerKeys, remediationKeys nodecache.Keys, podLabelKeys []string) ctrlcache.Options {
	nodes := sharedNodes{quarantineKeys: quarantineKeys, drainerKeys: drainerKeys, remediationKeys: remediationKeys}

	return ctrlcache.Options{
		DefaultTransform: ctrlcache.TransformStripManagedFields(),
		ByObject: map[client.Object]ctrlcache.ByObject{
			&v1alpha1.Incident{}:           {Transform: transformIncident(sharedIncident)},
			&corev1.Node{}:                 {Transform: nodes.node},
			&corev1.Pod{}:                  {Transform: sharedPod(podLabelKeys)},
			&v1alpha1.ValidationRequest{}:  {Transform: sharedValidationRequest},
			&v1alpha1.RemediationRequest{}: {Transform: remediationRequest},
			&resourcev1.ResourceClaim{}:    {Transform: resourceClaimTransform},
		},
	}
}

// Setup adds the field indexes to c, and starts the informer of the ResourceClaims when kinds has a device kind.
func Setup(ctx context.Context, c ctrlcache.Cache, kinds devices.Kinds) error {
	if err := c.IndexField(ctx, &corev1.Pod{}, NodeIndex, func(obj client.Object) []string {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod.Spec.NodeName == "" || IsDaemonSetOwned(pod.OwnerReferences) {
			return nil
		}

		return []string{pod.Spec.NodeName}
	}); err != nil {
		return fmt.Errorf("failed to index the pods by node: %w", err)
	}

	if err := c.IndexField(ctx, &v1alpha1.ValidationRequest{}, ValidationRequestNodeField,
		func(obj client.Object) []string {
			return obj.(*v1alpha1.ValidationRequest).TargetNodeNames()
		}); err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	if len(kinds) == 0 {
		return nil
	}

	if _, err := c.GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
		return fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
	}

	return nil
}

// sharedIncident keeps what any controller reads of an Incident: the common part, creation, finalizer, spec, sections.
func sharedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := Incident(incident)
	kept.CreationTimestamp = incident.CreationTimestamp
	kept.Finalizers = ownFinalizer(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)

	kept.Spec.NodeUID = incident.Spec.NodeUID
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Quarantine = incident.Status.Quarantine
	kept.Status.Drain = incident.Status.Drain
	kept.Status.Remediation = incident.Status.Remediation

	return kept
}

// sharedNodes keeps the fields of the Nodes that any controller reads, with the keys of the rules that read Nodes.
type sharedNodes struct {
	// quarantineKeys are the Node fields that the rules of the quarantine controller read.
	quarantineKeys nodecache.Keys
	// drainerKeys are the Node fields that the rules of the drainer read.
	drainerKeys nodecache.Keys
	// remediationKeys are the Node fields that the rules of the remediation controller read.
	remediationKeys nodecache.Keys
}

// node keeps what any controller reads of a Node: identity, creation, spec, rule metadata, rule keys and conditions.
func (s sharedNodes) node(obj any) (any, error) {
	node, ok := obj.(*corev1.Node)
	if !ok {
		return nil, fmt.Errorf("expected a Node, got %T", obj)
	}

	kept := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node.Name, UID: node.UID,
		ResourceVersion: node.ResourceVersion, CreationTimestamp: node.CreationTimestamp}}
	if s.quarantineKeys.HasNodeRule() || s.drainerKeys.HasNodeRule() || s.remediationKeys.HasNodeRule() {
		kept.ObjectMeta = *node.ObjectMeta.DeepCopy()
		kept.ManagedFields = nil
	}

	kept.Spec = *node.Spec.DeepCopy()
	kept.Labels, kept.Annotations = s.nodeMaps(node)
	kept.Status.Conditions = nodeConditions(node.Status.Conditions)

	return kept, nil
}

// nodeMaps returns the labels and the annotations of node that the rules of a controller read.
func (s sharedNodes) nodeMaps(node *corev1.Node) (map[string]string, map[string]string) {
	var labels, annotations map[string]string

	for _, kept := range []*corev1.Node{QuarantineNode(node, s.quarantineKeys), drainerNode(node, s.drainerKeys),
		drainerNode(node, s.remediationKeys)} {
		labels = union(labels, kept.Labels)
		annotations = union(annotations, kept.Annotations)
	}

	return labels, annotations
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

// sharedPod returns the transform that keeps the fields of a Pod that the drainer and the gang reconciler read.
func sharedPod(podLabelKeys []string) toolscache.TransformFunc {
	drained := drainerPodTransform(podLabelKeys...)

	return func(obj any) (any, error) {
		pod, ok := obj.(*corev1.Pod)
		if !ok {
			return nil, fmt.Errorf("expected a Pod, got %T", obj)
		}

		kept, err := drained(pod)
		if err != nil {
			return nil, err
		}

		shallow := *pod

		gangPod, err := gangPodTransform(&shallow)
		if err != nil {
			return nil, err
		}

		if gangFields := gangPod.(*corev1.Pod); len(gangFields.Spec.Volumes) > 0 {
			keptPod := kept.(*corev1.Pod)
			keptPod.Spec.NodeName = gangFields.Spec.NodeName
			keptPod.Spec.Volumes = gangFields.Spec.Volumes
			keptPod.Spec.SchedulingGroup = gangFields.Spec.SchedulingGroup
			keptPod.Status.PodIP = gangFields.Status.PodIP

			if IsDaemonSetOwned(pod.OwnerReferences) {
				keptPod.OwnerReferences = []metav1.OwnerReference{{Kind: "DaemonSet"}}
			}
		}

		return kept, nil
	}
}

// sharedValidationRequest keeps each field of a ValidationRequest but labels, other annotations and managed fields.
func sharedValidationRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	kept := *request
	kept.Labels = nil
	kept.Annotations = tracing.OnlyAnnotation(request.Annotations)
	kept.ManagedFields = nil

	return &kept, nil
}
