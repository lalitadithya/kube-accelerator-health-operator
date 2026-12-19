package controller

// This file says what the cache of the remediation stage keeps. The cache of production and the caches of the specs get
// the same options from CacheOptions.

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// CacheOptions returns the options of the cache of the manager of the stage. The cache keeps only what the stage reads
// (see cachedIncident and TransformRequest), and no managed fields.
func CacheOptions() cache.Options {
	return cache.Options{
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&v1alpha1.Incident{}:           {Transform: stage.TransformIncident(cachedIncident)},
			&v1alpha1.RemediationRequest{}: {Transform: TransformRequest},
		},
	}
}

// cachedIncident returns the part of incident that the stage reads. Each cache keeps the part of stage.CachedIncident.
// The stage also reads:
//   - the failures of the spec: a rule of a policy can read each field of a failure;
//   - the remediation section, its own section of the status.
//
// The cache drops the labels, the annotations, the finalizers, the node UID and the sections of the other stages. The
// stage reads the drain stage only through the condition Drained.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Remediation = incident.Status.Remediation

	return kept
}

// TransformRequest is the transform of the RemediationRequests in the cache of the stage. It keeps what the stage reads
// of a request: its name, its UID, its resourceVersion, its owner references, its target, its action, and the
// conditions of its status. The owner references give the Incident that controls the request. The target and the
// action tell whether the request is the request of the decision. The cache drops the labels, the annotations, the
// parameters and the other fields of the status.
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
