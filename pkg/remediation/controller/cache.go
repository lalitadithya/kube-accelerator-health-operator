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
			&v1alpha1.Incident{}:           {Transform: stage.TransformIncident(cachedIncident)},
			&v1alpha1.RemediationRequest{}: {Transform: TransformRequest},
		},
	}
}

// cachedIncident returns stage.CachedIncident of incident with the failures and the remediation section.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Remediation = incident.Status.Remediation

	return kept
}

// TransformRequest is the transform of the RemediationRequests in the cache: it keeps only what the stage reads.
func TransformRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.RemediationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a RemediationRequest, got %T", obj)
	}

	return &v1alpha1.RemediationRequest{
		TypeMeta: request.TypeMeta,
		ObjectMeta: metav1.ObjectMeta{
			Name:            request.Name,
			Namespace:       request.Namespace,
			UID:             request.UID,
			ResourceVersion: request.ResourceVersion,
			OwnerReferences: request.OwnerReferences,
		},
		Spec: v1alpha1.RemediationRequestSpec{ImpactSelector: request.Spec.ImpactSelector,
			RecoveryAction: request.Spec.RecoveryAction},
		Status: v1alpha1.RemediationRequestStatus{Conditions: request.Status.Conditions},
	}, nil
}
