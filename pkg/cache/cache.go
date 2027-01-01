package cache

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	resourcev1 "k8s.io/api/resource/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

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
func OptionsFor(nodeKeys Keys, podLabelKeys []string, kinds incidentv1alpha1.DeviceKinds) ctrlcache.Options {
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

// Setup adds the field indexes and, with a device kind, the informer of the ResourceClaims, and returns their objects.
func Setup(ctx context.Context, cache ctrlcache.Cache, kinds incidentv1alpha1.DeviceKinds) ([]client.Object, error) {
	if err := cache.IndexField(ctx, &corev1.Pod{}, NodeIndex, podNode); err != nil {
		return nil, fmt.Errorf("failed to index the pods by node: %w", err)
	}

	if err := cache.IndexField(ctx, &corev1.Pod{}, GangIndex, podGang); err != nil {
		return nil, fmt.Errorf("failed to index the pods by gang: %w", err)
	}

	err := cache.IndexField(ctx, &incidentv1alpha1.ValidationRequest{}, ValidationRequestNodeField, validationRequestNodes)
	if err != nil {
		return nil, fmt.Errorf("failed to index the ValidationRequests by node: %w", err)
	}

	err = cache.IndexField(ctx, &incidentv1alpha1.Incident{}, IncidentNodeField, incidentNode)
	if err != nil {
		return nil, fmt.Errorf("failed to index the Incidents by node: %w", err)
	}

	informers := []client.Object{
		&corev1.Pod{},
		&incidentv1alpha1.ValidationRequest{},
		&incidentv1alpha1.Incident{},
	}

	if len(kinds) == 0 {
		return informers, nil
	}

	if _, err := cache.GetInformer(ctx, &resourcev1.ResourceClaim{}); err != nil {
		return nil, fmt.Errorf("failed to add the informer of the ResourceClaims: %w", err)
	}

	return append(informers, &resourcev1.ResourceClaim{}), nil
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

// incidentNode returns the name of the Node of an Incident, the value of IncidentNodeField.
func incidentNode(obj client.Object) []string {
	return []string{obj.(*incidentv1alpha1.Incident).Spec.NodeMeta.Name}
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
