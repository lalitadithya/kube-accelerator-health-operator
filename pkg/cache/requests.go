package cache

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// remediationRequestTransform keeps of a RemediationRequest the fields that any controller reads, with shared strings.
func remediationRequestTransform(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.RemediationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a RemediationRequest, got %T", obj)
	}

	kept := &v1alpha1.RemediationRequest{
		TypeMeta: request.TypeMeta,
		// needed by remediation: the identity, the owner, which tells its own request from another one, and the deletion
		ObjectMeta: metav1.ObjectMeta{
			Name:              request.Name,
			Namespace:         request.Namespace,
			UID:               request.UID,
			ResourceVersion:   request.ResourceVersion,
			OwnerReferences:   request.OwnerReferences,
			DeletionTimestamp: request.DeletionTimestamp,
		},
		// needed by remediation: the entity and the action of the request, and its state
		Spec: v1alpha1.RemediationRequestSpec{ImpactSelector: request.Spec.ImpactSelector,
			RecoveryAction: request.Spec.RecoveryAction},
		Status: v1alpha1.RemediationRequestStatus{Conditions: request.Status.Conditions},
	}

	shareRemediationRequest(kept)

	return kept, nil
}

// drainRequestTransform keeps of a DrainRequest the fields that any controller reads.
func drainRequestTransform(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.DrainRequest)
	if !ok {
		return nil, fmt.Errorf("expected a DrainRequest, got %T", obj)
	}

	return &v1alpha1.DrainRequest{
		TypeMeta: request.TypeMeta,
		// needed by drainer: the identity, and the owner, which tells the DrainRequests of an Incident
		ObjectMeta: metav1.ObjectMeta{
			Name:            request.Name,
			Namespace:       request.Namespace,
			UID:             request.UID,
			ResourceVersion: request.ResourceVersion,
			OwnerReferences: request.OwnerReferences,
		},
		// needed by drainer: the condition DrainComplete
		Status: v1alpha1.DrainRequestStatus{Conditions: request.Status.Conditions},
	}, nil
}

// validationRequestTransform keeps of a ValidationRequest each field but its labels, other annotations, managed fields.
func validationRequestTransform(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	// needed by lifecycle (the spec, the status, the trace) and remediation (the owner, the status, the trace)
	kept := *request
	kept.Labels = nil
	kept.Annotations = tracing.OnlyAnnotation(request.Annotations)
	kept.ManagedFields = nil

	shareValidationRequest(&kept)

	return &kept, nil
}
