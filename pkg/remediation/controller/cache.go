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
//   - the remediation section, its own section of the status;
//   - the devices of the drain section: an action outside a partial drain gets no request. This is a read of the
//     section of another stage.
//
// The cache drops the labels, the annotations, the finalizers, the node UID and the other sections of the status.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Remediation = incident.Status.Remediation

	if drain := incident.Status.Drain; drain != nil {
		kept.Status.Drain = &v1alpha1.DrainStatus{Devices: drain.Devices}
	}

	return kept
}

// TransformRequest is the transform of the RemediationRequests in the cache of the stage. It keeps what the stage reads
// of a request: its name, its UID, its resourceVersion, its owner references, and the conditions of its status. The
// owner references give the Incident that controls the request. The stage reads the spec of a request only from the
// API server. The cache drops the labels, the annotations, the spec and the other fields of the status.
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
		Status: v1alpha1.RemediationRequestStatus{Conditions: request.Status.Conditions},
	}, nil
}
