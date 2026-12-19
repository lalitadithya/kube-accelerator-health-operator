package controller

// This file says what the cache of the revalidation stage keeps. The cache of production and the caches of the specs
// get the same options from CacheOptions.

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
			&v1alpha1.Incident{}:          {Transform: stage.TransformIncident(cachedIncident)},
			&v1alpha1.ValidationRequest{}: {Transform: TransformRequest},
		},
	}
}

// cachedIncident returns the part of incident that the stage reads. Each cache keeps the part of stage.CachedIncident.
// The stage also reads:
//   - the failures of the spec: a rule of a policy can read each field of a failure;
//   - the revalidation section, its own section of the status;
//   - the devices of the drain section: only a full drain gets a validation;
//   - whether the remediation section exists: a section with no condition Remediated is a remediation that did not
//     end. The cache keeps an empty section in its place.
//
// The last two are reads of the sections of other stages. The cache drops the labels, the annotations, the finalizers,
// the node UID and the other sections of the status.
func cachedIncident(incident *v1alpha1.Incident) *v1alpha1.Incident {
	kept := stage.CachedIncident(incident)
	kept.Spec.Incidents = incident.Spec.Incidents
	kept.Status.Revalidation = incident.Status.Revalidation

	if drain := incident.Status.Drain; drain != nil {
		kept.Status.Drain = &v1alpha1.DrainStatus{Devices: drain.Devices}
	}

	if incident.Status.Remediation != nil {
		kept.Status.Remediation = &v1alpha1.RemediationStatus{}
	}

	return kept
}

// TransformRequest is the transform of the ValidationRequests in the cache of the stage. It keeps what the stage reads
// of a request:
//   - its name, its UID, its resourceVersion, and its owner references, which give the Incident that controls it;
//   - the phase, the skipped nodes and the conditions of its status;
//   - the test, the outcome, the error code and the message of each result, for the message of a failure.
//
// The cache drops the labels, the annotations, the spec and the other fields of the status.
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
