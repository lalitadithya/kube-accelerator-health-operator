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
)

// State is the state of a ValidationRequest of the remediation stage.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRState
type State string

// The states of a ValidationRequest.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStateInProgress
const (
	// StateInProgress is the state of a request with no phase, or with the phase Pending or Running.
	StateInProgress State = "InProgress"
	// StateSucceeded is the state of a request that ran each of its tests on its target and succeeded.
	StateSucceeded State = "Succeeded"
	// StateFailed is the state of a request that failed, or that did not test its node or skipped a test.
	StateFailed State = "Failed"
)

// maxReportedResults is the maximum number of results that the message of a failed validation names.
const maxReportedResults = 5

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// Client creates the ValidationRequests of the remediation stage.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient
type Client struct {
	// client is the client of the manager, which reads from the cache.
	client client.Client
}

// NewClient returns a Client that reads the cache and writes with kubeClient.
func NewClient(kubeClient client.Client) *Client {
	return &Client{client: kubeClient}
}

// Create applies the ValidationRequest named name, which incident controls and which runs tests on target.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.CreateValidationRequest
func (c *Client) Create(
	ctx context.Context,
	incident *incidentv1alpha1.Incident,
	name string,
	target incidentv1alpha1.ValidationTarget,
	tests []string,
) (*incidentv1alpha1.ValidationRequest, error) {
	logger := klog.FromContext(ctx)

	validationRequest := &incidentv1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: incidentv1alpha1.ValidationRequestSpec{
			Targets: []incidentv1alpha1.ValidationTarget{target},
			Tests:   tests,
			Trigger: incidentv1alpha1.ValidationTriggerRevalidation,
		},
	}

	err := controllerutil.SetControllerReference(
		incident,
		validationRequest,
		c.client.Scheme(),
		controllerutil.WithBlockOwnerDeletion(false),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to set the owner of ValidationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, c.client, c.client, incident, validationRequest, fieldManager)
	if err != nil {
		return nil, fmt.Errorf("failed to apply the ValidationRequest %s: %w", name, err)
	}

	logger.V(2).Info("Applied the ValidationRequest",
		"node", incidentv1alpha1.NodeName(&incident.Spec),
		"validationRequest", name,
		"tests", tests,
		"created", created)

	return validationRequest, nil
}

// StateOf returns the state of request, with a message for a request that did not succeed or skipped a test.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
func StateOf(validationRequest *incidentv1alpha1.ValidationRequest) (State, string) {
	skipped := validationRequest.Status.Skipped

	switch validationRequest.Status.Phase {
	case incidentv1alpha1.ValidationPhaseSucceeded:
		switch {
		case skipped != nil && len(skipped.Nodes) > 0:
			return StateFailed, fmt.Sprintf(
				"The ValidationRequest %s did not test its node: it no longer exists",
				validationRequest.Name,
			)
		case skipped != nil && len(skipped.Tests) > 0:
			return StateFailed, fmt.Sprintf(
				"The ValidationRequest %s skipped the tests %s: they need more nodes in a run",
				validationRequest.Name,
				strings.Join(skipped.Tests, ", "),
			)
		}

		return StateSucceeded, ""
	case incidentv1alpha1.ValidationPhaseFailed:
		return StateFailed, failureMessage(validationRequest)
	case incidentv1alpha1.ValidationPhasePending, incidentv1alpha1.ValidationPhaseRunning:
	}

	return StateInProgress, ""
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
