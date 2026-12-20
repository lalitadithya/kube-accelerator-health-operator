package controller

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the options of the cache of the stage, which keeps only what the stage reads.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}:          {Transform: stage.TransformIncident(cachedIncident)},
			&v1alpha1.ValidationRequest{}: {Transform: TransformRequest},
		},
	}
}

// cachedIncident returns stage.CachedIncident of incident with the failures and the revalidation section.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Revalidation = incident.Status.Revalidation

	return kept
}

// TransformRequest is the transform of the ValidationRequests in the cache: it keeps only what the stage reads.
func TransformRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	status := v1alpha1.ValidationRequestStatus{Phase: request.Status.Phase, Conditions: request.Status.Conditions}
	if skipped := request.Status.Skipped; skipped != nil {
		status.Skipped = &v1alpha1.SkippedStatus{Nodes: skipped.Nodes}
	}

	for _, result := range request.Status.Results {
		status.Results = append(status.Results, v1alpha1.ValidationResult{Test: result.Test, Outcome: result.Outcome,
			ErrorCode: result.ErrorCode, Message: result.Message})
	}

	return &v1alpha1.ValidationRequest{
		TypeMeta: request.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            request.Name,
			Namespace:       request.Namespace,
			UID:             request.UID,
			ResourceVersion: request.ResourceVersion,
			OwnerReferences: request.OwnerReferences,
		},
		Status: status,
	}, nil
}
