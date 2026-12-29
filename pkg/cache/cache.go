package cache

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	resourcev1 "k8s.io/api/resource/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// NodeIndex is the field index of the pods by the name of their node. The index has no DaemonSet pod.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndex
const NodeIndex = "spec.nodeName"

// ValidationRequestNodeField indexes the ValidationRequests by the names of the nodes that they target.
const ValidationRequestNodeField = ".spec.targets.name"

// IncidentNodeField indexes the Incidents by the name of their Node, from spec.nodeMeta.
const IncidentNodeField = ".spec.nodeMeta.name"

// GangIndex is the field index of the gang pods by the name of the ConfigMap of their gang volume.
const GangIndex = ".spec.volumes.gangConfigMap"

// DrainRequestIncidentField indexes the DrainRequests by the UID of the Incident that controls them.
const DrainRequestIncidentField = ".metadata.ownerReferences.incidentUID"

// noDaemonSetPods selects the pods with no label pod-template-generation, which Kubernetes sets on each DaemonSet pod.
var noDaemonSetPods = labels.NewSelector().Add(noLabel(extensionsv1beta1.DaemonSetTemplateGenerationKey))

// noLabel returns the requirement that an object has no label key. The key must be valid.
func noLabel(key string) labels.Requirement {
	requirement, err := labels.NewRequirement(key, selection.DoesNotExist, nil)
	utilruntime.Must(err)

	return *requirement
}

// hasLabel returns the requirement that an object has the label key, with any value. The key must be valid.
func hasLabel(key string) labels.Requirement {
	requirement, err := labels.NewRequirement(key, selection.Exists, nil)
	utilruntime.Must(err)

	return *requirement
}

// Options returns the options of the cache of the controller-manager, for the rules, the criteria and the device kinds.
func Options(
	policies *pipelinepolicy.Policies,
	newNodeRules []lifecyclepolicy.Rule,
	criteria *readiness.Criteria,
	kinds incidentv1alpha1.DeviceKinds,
) ctrlcache.Options {
	keys := NodeKeys(policies)
	addNewNodeKeys(&keys, newNodeRules, criteria)

	options := OptionsFor(keys, PodLabelKeys(policies), kinds)

	if watch := ResourceSliceWatch(newNodeRules, criteria); watch.Enabled {
		options.ByObject[&resourcev1.ResourceSlice{}] = ctrlcache.ByObject{
			Transform: resourceSliceTransform(watch.Drivers),
		}
	}

	return options
}

// OptionsFor returns the options of the cache with the Node keys and the pod label keys of the rules, and the kinds.
func OptionsFor(nodeKeys nodecache.Keys, podLabelKeys []string, kinds incidentv1alpha1.DeviceKinds) ctrlcache.Options {
	return ctrlcache.Options{
		DefaultTransform: ctrlcache.TransformStripManagedFields(),
		ByObject: map[client.Object]ctrlcache.ByObject{
			&incidentv1alpha1.Incident{}:           {Transform: incidentTransform},
			&corev1.Node{}:                         {Transform: nodeTransform(nodeKeys)},
			&corev1.Pod{}:                          {Label: noDaemonSetPods, Transform: podTransform(podLabelKeys, kinds)},
			&incidentv1alpha1.ValidationRequest{}:  {Transform: validationRequestTransform},
			&incidentv1alpha1.RemediationRequest{}: {Transform: remediationRequestTransform},
			&incidentv1alpha1.DrainRequest{}:       {Transform: drainRequestTransform},
			&resourcev1.ResourceClaim{}:            {Transform: resourceClaimTransform},
		},
	}
}

// Setup adds the field indexes to cache, and starts the informer of the ResourceClaims when kinds has a device kind.
func Setup(ctx context.Context, cache ctrlcache.Cache, kinds incidentv1alpha1.DeviceKinds) error {
	if err := cache.IndexField(ctx, &corev1.Pod{}, NodeIndex, podNode); err != nil {
		return fmt.Errorf("failed to index the pods by node: %w", err)
	}

	if err := cache.IndexField(ctx, &corev1.Pod{}, GangIndex, podGang); err != nil {
		return fmt.Errorf("failed to index the pods by gang: %w", err)
	}

	err := cache.IndexField(ctx, &incidentv1alpha1.ValidationRequest{}, ValidationRequestNodeField, validationRequestNodes)
	if err != nil {
		return fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	err = cache.IndexField(ctx, &incidentv1alpha1.Incident{}, IncidentNodeField, incidentNode)
	if err != nil {
		return fmt.Errorf("failed to index the Incidents by node: %w", err)
	}

	err = cache.IndexField(ctx, &incidentv1alpha1.DrainRequest{}, DrainRequestIncidentField, drainRequestIncident)
	if err != nil {
		return fmt.Errorf("failed to index the DrainRequests by Incident: %w", err)
	}

	if len(kinds) == 0 {
		return nil
	}

	if _, err := cache.GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
		return fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
	}

	return nil
}

// podNode returns the node of a pod that is not of a DaemonSet, the value of NodeIndex, or none.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeIndexFunc
func podNode(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	unscheduled := pod.Spec.NodeName == ""
	if unscheduled || IsDaemonSetOwned(pod.OwnerReferences) {
		return nil
	}

	return []string{pod.Spec.NodeName}
}

// validationRequestNodes returns the nodes that a ValidationRequest targets, the values of ValidationRequestNodeField.
func validationRequestNodes(obj client.Object) []string {
	return obj.(*incidentv1alpha1.ValidationRequest).TargetNodeNames()
}

// incidentNode returns the name of the Node of an Incident, the value of IncidentNodeField, or none.
func incidentNode(obj client.Object) []string {
	if nodeName := incidentv1alpha1.NodeName(&obj.(*incidentv1alpha1.Incident).Spec); nodeName != "" {
		return []string{nodeName}
	}

	return nil
}

// drainRequestIncident returns the UID of the Incident that controls a DrainRequest, the index value, or none.
func drainRequestIncident(obj client.Object) []string {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != "Incident" {
		return nil
	}

	return []string{string(owner.UID)}
}

// podGang returns the ConfigMap of the gang volume of a pod, the value of GangIndex, or none.
func podGang(obj client.Object) []string {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return nil
	}

	if name := GangConfigMap(pod); name != "" {
		return []string{name}
	}

	return nil
}
