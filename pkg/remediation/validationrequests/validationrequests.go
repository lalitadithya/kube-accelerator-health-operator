package validationrequests

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Create applies the ValidationRequest named name, which incident controls and refers to, and which tests target.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.CreateValidationRequest
func Create(
	ctx context.Context,
	kubeClient client.Client,
	incident *incidentv1alpha1.Incident,
	name string,
	target incidentv1alpha1.ValidationTarget,
	tests []string,
) (*incidentv1alpha1.ValidationRequest, error) {
	logger := klog.FromContext(ctx)

	incidentRef, err := kubeclient.TypedReference(incident, kubeClient.Scheme())
	if err != nil {
		return nil, fmt.Errorf("failed to refer to the Incident of ValidationRequest %s: %w", name, err)
	}

	validationRequest := &incidentv1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.ValidationRequestSpec{
			Targets:     []incidentv1alpha1.ValidationTarget{target},
			Tests:       tests,
			Trigger:     incidentv1alpha1.ValidationTriggerRevalidation,
			IncidentRef: &incidentRef,
		},
	}

	err = controllerutil.SetControllerReference(
		incident,
		validationRequest,
		kubeClient.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of ValidationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(
		ctx,
		kubeClient,
		kubeClient,
		incident,
		validationRequest,
		sharedtypes.RemediationController,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the ValidationRequest %s: %w", name, err)
	}

	logger.V(2).Info("Applied the ValidationRequest",
		"node", incident.Spec.NodeMeta.Name,
		"validationRequest", name,
		"tests", tests,
		"created", created)

	return validationRequest, nil
}

// StateOf returns the state of request, with a message for a request that did not succeed or skipped a test.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
func StateOf(validationRequest *incidentv1alpha1.ValidationRequest) (sharedtypes.RequestState, string) {
	skipped := validationRequest.Status.Skipped

	switch validationRequest.Status.Phase {
	case incidentv1alpha1.ValidationPhaseSucceeded:
		switch {
		case skipped != nil && len(skipped.Nodes) > 0:
			return sharedtypes.RequestStateFailed, fmt.Sprintf(
				"The ValidationRequest %s did not test its node: it no longer exists",
				validationRequest.Name,
			)
		case skipped != nil && len(skipped.Tests) > 0:
			return sharedtypes.RequestStateFailed, fmt.Sprintf(
				"The ValidationRequest %s skipped the tests %s: they need more nodes in a run",
				validationRequest.Name,
				strings.Join(skipped.Tests, ", "),
			)
		}

		return sharedtypes.RequestStateSucceeded, ""
	case incidentv1alpha1.ValidationPhaseFailed:
		return sharedtypes.RequestStateFailed, failureMessage(validationRequest)
	case incidentv1alpha1.ValidationPhasePending, incidentv1alpha1.ValidationPhaseRunning:
	}

	return sharedtypes.RequestStateInProgress, ""
}

// failureMessage describes a ValidationRequest that failed, with the results of the tests that did not pass.
func failureMessage(validationRequest *incidentv1alpha1.ValidationRequest) string {
	var failed []string

	for _, result := range validationRequest.Status.Results {
		if result.Outcome == incidentv1alpha1.ValidationOutcomePassed {
			continue
		}

		detail := fmt.Sprintf("%s %s", result.Test, result.Outcome)
		if result.ErrorCode != "" {
			detail += " " + result.ErrorCode
		}

		if result.Message != "" {
			detail += ": " + result.Message
		}

		failed = append(failed, detail)
	}

	if len(failed) == 0 {
		return fmt.Sprintf("The ValidationRequest %s failed", validationRequest.Name)
	}

	if len(failed) > maxReportedResults {
		failed = append(failed[:maxReportedResults], fmt.Sprintf("%d more", len(failed)-maxReportedResults))
	}

	return fmt.Sprintf("The ValidationRequest %s failed: %s", validationRequest.Name, strings.Join(failed, "; "))
}
