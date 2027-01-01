package cache

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// remediationRequestTransform keeps of a RemediationRequest the fields that any controller reads, with shared strings.
func remediationRequestTransform(obj any) (any, error) {
	remediationRequest, ok := obj.(*incidentv1alpha1.RemediationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a RemediationRequest, got %T", obj)
	}

	kept := &incidentv1alpha1.RemediationRequest{
		TypeMeta: remediationRequest.TypeMeta,
		// needed by remediation: the identity, the owner, which tells its own request from another one, and the deletion
		ObjectMeta: metav1.ObjectMeta{
			Name:              remediationRequest.Name,
			Namespace:         remediationRequest.Namespace,
			UID:               remediationRequest.UID,
			ResourceVersion:   remediationRequest.ResourceVersion,
			OwnerReferences:   remediationRequest.OwnerReferences,
			DeletionTimestamp: remediationRequest.DeletionTimestamp,
		},
		// needed by remediation: the entity and the action of the request, and its state
		Spec: incidentv1alpha1.RemediationRequestSpec{
			ImpactSelector: remediationRequest.Spec.ImpactSelector,
			RecoveryAction: remediationRequest.Spec.RecoveryAction,
		},
		Status: incidentv1alpha1.RemediationRequestStatus{Conditions: remediationRequest.Status.Conditions},
	}

	shareRemediationRequest(kept)

	return kept, nil
}

// drainRequestTransform keeps of a DrainRequest the fields that any controller reads.
func drainRequestTransform(obj any) (any, error) {
	drainRequest, ok := obj.(*incidentv1alpha1.DrainRequest)
	if !ok {
		return nil, fmt.Errorf("expected a DrainRequest, got %T", obj)
	}

	return &incidentv1alpha1.DrainRequest{
		TypeMeta: drainRequest.TypeMeta,
		// needed by drainer: the identity, the delete, the owner and the plan, which tell the request of a drain plan
		ObjectMeta: metav1.ObjectMeta{
			Name:              drainRequest.Name,
			Namespace:         drainRequest.Namespace,
			UID:               drainRequest.UID,
			ResourceVersion:   drainRequest.ResourceVersion,
			DeletionTimestamp: drainRequest.DeletionTimestamp,
			OwnerReferences:   drainRequest.OwnerReferences,
			Annotations:       planAnnotation(drainRequest.Annotations),
		},
		// needed by drainer: the condition DrainComplete
		Status: incidentv1alpha1.DrainRequestStatus{Conditions: drainRequest.Status.Conditions},
	}, nil
}

// planAnnotation returns the annotation DrainPlanAnnotation of annotations alone, or none.
func planAnnotation(annotations map[string]string) map[string]string {
	plan, found := annotations[incidentv1alpha1.DrainPlanAnnotation]
	if !found {
		return nil
	}

	return map[string]string{incidentv1alpha1.DrainPlanAnnotation: plan}
}

// validationRequestTransform keeps a ValidationRequest but labels, other annotations, managed fields and incidentRef.
func validationRequestTransform(obj any) (any, error) {
	validationRequest, ok := obj.(*incidentv1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	// needed by validation: the spec, the status, the trace
	// needed by newnodegate and remediation: the owner, the status, the trace
	kept := *validationRequest
	kept.Labels = nil
	kept.Annotations = tracing.OnlyAnnotation(validationRequest.Annotations)
	kept.ManagedFields = nil
	kept.Spec.IncidentRef = nil

	shareValidationRequest(&kept)

	return &kept, nil
}
