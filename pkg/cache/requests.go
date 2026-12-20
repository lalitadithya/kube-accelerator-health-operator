package cache

import (
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// remediationRequest keeps only the fields of a RemediationRequest that the remediation reads.
func remediationRequest(obj any) (any, error) {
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

// remediationValidationRequest keeps only the fields of a ValidationRequest that the remediation reads.
func remediationValidationRequest(obj any) (any, error) {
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

// lifecycleValidationRequest drops the fields that the lifecycle reconcilers do not read, but keeps the trace context.
func lifecycleValidationRequest(obj any) (any, error) {
	request, ok := obj.(*v1alpha1.ValidationRequest)
	if !ok {
		return nil, fmt.Errorf("expected a ValidationRequest, got %T", obj)
	}

	request.Labels = nil
	request.Annotations = tracing.OnlyAnnotation(request.Annotations)
	request.OwnerReferences = nil
	request.ManagedFields = nil

	return request, nil
}
