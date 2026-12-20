package validationrequests

import (
	"context"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	// StateSucceeded is the state of a request that tested its target and succeeded.
	StateSucceeded State = "Succeeded"
	// StateFailed is the state of a request that failed, or that did not test its node.
	StateFailed State = "Failed"
)

// maxReportedResults is the maximum number of results that the message of a failed validation names.
const maxReportedResults = 5

// fieldManager is the field manager of the applies of the remediation controller.
const fieldManager = "remediation"

// Client creates the ValidationRequests of the remediation stage and reads them from the cache.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient
type Client struct {
	// client is the client of the manager, which reads from the cache.
	client client.Client
	// scheme gives the kind of the Incident for the owner reference of a request.
	scheme *runtime.Scheme
}

// NewClient returns a Client that reads the cache and writes with c.
func NewClient(c client.Client, scheme *runtime.Scheme) *Client {
	return &Client{client: c, scheme: scheme}
}

// Get returns the ValidationRequest named name that incident controls, from the cache, or nil when there is none.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (c *Client) Get(ctx context.Context, incident *v1alpha1.Incident, name string) (*v1alpha1.ValidationRequest,
	error) {
	request := &v1alpha1.ValidationRequest{}

	err := c.client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read the ValidationRequest %s from the cache: %w", name, err)
	}

	if !metav1.IsControlledBy(request, incident) {
		return nil, fmt.Errorf("%w: ValidationRequest %s is not controlled by Incident %s", kubeclient.ErrOwnerMismatch,
			name, incident.Name)
	}

	return request, nil
}

// Create applies the ValidationRequest named name, which incident controls and which runs tests on target.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.CreateValidationRequest
func (c *Client) Create(ctx context.Context, incident *v1alpha1.Incident, name string, target v1alpha1.ValidationTarget,
	tests []string) (*v1alpha1.ValidationRequest, error) {
	request := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.ValidationRequestSpec{
			Targets: []v1alpha1.ValidationTarget{target},
			Tests:   tests,
			Trigger: v1alpha1.ValidationTriggerRevalidation,
		},
	}

	if err := controllerutil.SetControllerReference(incident, request, c.scheme,
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of ValidationRequest %s: %w", name, err)
	}

	created, err := kubeclient.ApplyControlled(ctx, c.client, c.client, incident, request, fieldManager)
	if err != nil {
		return nil, err
	}

	klog.FromContext(ctx).V(2).Info("Applied the ValidationRequest", "node", incident.Name, "request", name,
		"tests", tests, "created", created)

	return request, nil
}

// StateOf returns the state of request, with a message for a request that did not succeed.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.checkCondition
func StateOf(request *v1alpha1.ValidationRequest) (State, string, error) {
	switch request.Status.Phase {
	case v1alpha1.ValidationPhaseSucceeded:
		if skipped := request.Status.Skipped; skipped != nil && len(skipped.Nodes) > 0 {
			return StateFailed, fmt.Sprintf("The ValidationRequest %s did not test its node: it no longer exists",
				request.Name), nil
		}

		return StateSucceeded, "", nil
	case v1alpha1.ValidationPhaseFailed:
		return StateFailed, failureMessage(request), nil
	case "", v1alpha1.ValidationPhasePending, v1alpha1.ValidationPhaseRunning:
		return StateInProgress, "", nil
	default:
		return "", "", fmt.Errorf("the ValidationRequest %s has the phase %q, which the stage does not know",
			request.Name, request.Status.Phase)
	}
}

// failureMessage describes a ValidationRequest that failed, with the results of the tests that did not pass.
func failureMessage(request *v1alpha1.ValidationRequest) string {
	var failed []string

	for _, result := range request.Status.Results {
		if result.Outcome == v1alpha1.ValidationOutcomePassed {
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
		return fmt.Sprintf("The ValidationRequest %s failed", request.Name)
	}

	if len(failed) > maxReportedResults {
		failed = append(failed[:maxReportedResults], fmt.Sprintf("%d more", len(failed)-maxReportedResults))
	}

	return fmt.Sprintf("The ValidationRequest %s failed: %s", request.Name, strings.Join(failed, "; "))
}
