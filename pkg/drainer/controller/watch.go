package controller

import (
	"context"
	"maps"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// incidentKind is the kind of the Incidents in the owner references, in each API group that serves them.
const incidentKind = "Incident"

// incidentOfPod returns the requests of the Incidents of the node of a pod, from the index of their nodeMeta.
func (r *Reconciler) incidentOfPod(ctx context.Context, obj client.Object) []reconcile.Request {
	pod, ok := obj.(*corev1.Pod)
	if !ok || pod.Spec.NodeName == "" {
		return nil
	}

	return stage.IncidentRequests(ctx, r.client, pod.Spec.NodeName)
}

// incidentsToPlan returns the requests of the quarantined Incidents of a Node with no drain plan at their generation.
func (r *Reconciler) incidentsToPlan(ctx context.Context, node client.Object) []reconcile.Request {
	list := &incidentv1alpha1.IncidentList{}

	err := r.client.List(
		ctx,
		list,
		client.MatchingFields{healthcache.IncidentNodeField: node.GetName()},
		client.UnsafeDisableDeepCopy,
	)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Failed to list the Incidents of a node", "node", node.GetName())

		return nil
	}

	var requests []reconcile.Request

	for i := range list.Items {
		incident := &list.Items[i]
		_, observedGeneration := storedPlan(incident)

		quarantined := stage.Reports(incident, incidentv1alpha1.ConditionQuarantined, incidentv1alpha1.ReasonSucceeded)
		if quarantined && observedGeneration != incident.Generation {
			requests = append(requests, reconcile.Request{NamespacedName: types.NamespacedName{Name: incident.Name}})
		}
	}

	return requests
}

// drainNodeKeys returns the Node keys that the Node rules of the rules with a drain section read.
func drainNodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	keys := nodecache.NewPruningKeys()

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		for _, nodeRule := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if nodeRule.Kind == incidentv1alpha1.RuleKindNode {
				keys.AddNodeExpression(nodeRule.Expression)
			}
		}
	}

	return keys
}

// drainLabelsChanged passes only the Node updates that change a label that keys keep: a label of the drain rules.
func drainLabelsChanged(keys nodecache.Keys) predicate.Funcs {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		UpdateFunc: func(update event.UpdateEvent) bool {
			oldLabels := keys.RetainLabels(update.ObjectOld.GetLabels())
			newLabels := keys.RetainLabels(update.ObjectNew.GetLabels())

			return !maps.Equal(oldLabels, newLabels)
		},
	}
}

// drainInputsDiffer reports whether two versions of an Incident differ in a field that the drain reads.
func drainInputsDiffer(oldIncident, newIncident *incidentv1alpha1.Incident) bool {
	conditionsChanged := stage.ConditionsDiffer(
		oldIncident,
		newIncident,
		incidentv1alpha1.ConditionQuarantined,
		conditionType,
	)
	sectionChanged := !apiequality.Semantic.DeepEqual(oldIncident.Status.Drain, newIncident.Status.Drain)

	return stage.GenerationOrDeleteDiffers(oldIncident, newIncident) || conditionsChanged || sectionChanged
}

// incidentOfDrainRequest returns the request of the Incident that controls a DrainRequest.
func incidentOfDrainRequest(_ context.Context, obj client.Object) []reconcile.Request {
	owner := metav1.GetControllerOf(obj)
	if owner == nil || owner.Kind != incidentKind {
		return nil
	}

	return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: owner.Name}}}
}
