package controller

import (
	"context"
	"fmt"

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
	name := drainrequests.RequestName(incident, plan)

	drainRequest, complete, err := drainrequests.Find(ctx, r.client, r.namespace, incident, name)
	if err != nil {
		return nil, fmt.Errorf("failed to find the DrainRequest %s: %w", name, err)
	}

	nothingToCreate := complete || drainRequest != nil || len(podsToDrain) == 0
	if nothingToCreate {
		return drainRequest, nil
	}

	return drainrequests.Create(ctx, r.client, incident, r.namespace, name, podsToDrain)
}
