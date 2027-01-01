package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/drainer/drainrequests"
)

// runExternalDrain gives the pods of the mode External to a drain plugin, and returns the DrainRequest it waits for.
// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop.go: Reconciler.runCustomDrain
// NVSentinel: node-drainer/pkg/evaluator/evaluator.go: NodeDrainEvaluator.evaluateCustomDrain
func (r *Reconciler) runExternalDrain(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	plan *incidentv1alpha1.DrainPlan,
	podsToDrain map[string][]string,
) (*incidentv1alpha1.DrainRequest, error) {
	key := client.ObjectKey{Namespace: r.namespace, Name: drainrequests.RequestName(incident.Spec.NodeMeta.Name)}
	drainRequest := &incidentv1alpha1.DrainRequest{}

	err := r.client.Get(ctx, key, drainRequest)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("failed to read the DrainRequest %s: %w", key.Name, err)
		}

		if len(podsToDrain) == 0 {
			return nil, nil
		}

		return drainrequests.Create(ctx, r.client, incident, plan, r.namespace, podsToDrain)
	}

	complete := meta.IsStatusConditionTrue(drainRequest.Status.Conditions, incidentv1alpha1.ConditionDrainComplete)
	ofPlan := drainrequests.OfPlan(drainRequest, incident, plan)
	deleted := drainRequest.DeletionTimestamp != nil

	switch {
	case ofPlan && complete:
		return nil, nil
	case ofPlan, !complete, deleted:
		return drainRequest, nil
	case len(podsToDrain) == 0:
		return nil, nil
	}

	err = r.client.Delete(ctx, drainRequest, client.Preconditions{UID: &drainRequest.UID})
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("failed to delete the complete DrainRequest %s of an older plan: %w", key.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Deleted the complete DrainRequest of an older plan: the next reconcile creates "+
		"the DrainRequest of the plan",
		"node", incident.Spec.NodeMeta.Name,
		"drainRequest", key.Name)

	return drainRequest, nil
}
