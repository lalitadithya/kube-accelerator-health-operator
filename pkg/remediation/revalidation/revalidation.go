// Package revalidation creates the ValidationRequests of the remediation stage, which test a node after its
// failures are resolved, and reads their state. It is the validation package of the fault-quarantine of NVSentinel,
// which creates the ValidationRequest of a node when the quarantine session of the node ends, for the one kind of
// request that the core fills from the Incident in place of a template.
package revalidation

import (
	"context"
	"errors"
	"fmt"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// State is the state of a ValidationRequest of a revalidation.
type State string

const (
	StateNotFound   State = "NotFound"
	StateInProgress State = "InProgress"
	StateSucceeded  State = "Succeeded"
	StateFailed     State = "Failed"
)

// ErrRequestOwnerMismatch reports that a ValidationRequest of another Incident, or of nobody, holds the name of the
// request of an Incident: for example the request of an earlier Incident of the node, which the garbage collector has
// not deleted yet. Callers keep that request and wait.
var ErrRequestOwnerMismatch = errors.New("existing ValidationRequest belongs to another Incident")

// maxReportedResults bounds the results that the message of a failed revalidation names.
const maxReportedResults = 5

// Client creates the ValidationRequests of the revalidations and reads them.
type Client struct {
	client client.Client // the client of the manager, which reads the ValidationRequests from the cache
	reader client.Reader // reads the API server
	scheme *runtime.Scheme
}

// NewClient returns a Client that writes and reads the ValidationRequests with c, which reads the cache of the
// manager, and reads the API server with reader where the cache can lag.
func NewClient(c client.Client, reader client.Reader, scheme *runtime.Scheme) *Client {
	return &Client{client: c, reader: reader, scheme: scheme}
}

// Name returns the name of the ValidationRequest that validates the node of the Incident named incident after its
// failures are resolved. It is the name of the RemediationRequest of the first step of the recovery ladder, as in the
// design document: the request and its revalidation are one attempt.
func Name(incident string) string {
	return requests.Name(incident)
}

// Create creates the ValidationRequest named name, which runs tests on the node of incident with the trigger
// Revalidation (CreateValidationRequest of fault-quarantine). The Incident controls the request, in place of the Node in
// fault-quarantine, so the request goes with the Incident, and its changes queue the Incident. An existing request
// with the name that the Incident controls counts as created, as an existing ValidationRequest does in
// fault-quarantine: a pass after a crash finds it. Another request with the name gives ErrRequestOwnerMismatch.
func (c *Client) Create(ctx context.Context, incident *v1alpha1.Incident, name string,
	tests []string) (*v1alpha1.ValidationRequest, error) {
	request := &v1alpha1.ValidationRequest{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1alpha1.ValidationRequestSpec{
			Targets: []v1alpha1.ValidationTarget{{Name: incident.Name}},
			Tests:   tests,
			Trigger: v1alpha1.ValidationTriggerRevalidation,
		},
	}

	// The reference does not block the deletion of the Incident, so the controller needs no write of its finalizers.
	if err := controllerutil.SetControllerReference(incident, request, c.scheme,
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of ValidationRequest %s: %w", name, err)
	}

	err := c.client.Create(ctx, request)
	if err == nil {
		return request, nil
	}

	if !apierrors.IsAlreadyExists(err) {
		return nil, fmt.Errorf("failed to create ValidationRequest %s: %w", name, err)
	}

	existing := &v1alpha1.ValidationRequest{}
	if err := c.reader.Get(ctx, client.ObjectKeyFromObject(request), existing); err != nil {
		return nil, fmt.Errorf("failed to read the existing ValidationRequest %s: %w", name, err)
	}

	if !Owned(existing, incident) {
		return nil, fmt.Errorf("%w: ValidationRequest %s is not controlled by Incident %s", ErrRequestOwnerMismatch,
			name, incident.Name)
	}

	return existing, nil
}

// State returns the state of the ValidationRequest named name, with a message for a request that did not succeed. A
// request that does not exist, or that incident does not control, is StateNotFound. Any other read error is returned,
// because it says nothing about the request.
//
// A request that succeeded but skipped the node, because the node no longer exists, tested nothing: it is
// StateFailed.
func (c *Client) State(ctx context.Context, incident *v1alpha1.Incident, name string) (State, string, error) {
	request, err := c.Get(ctx, name)
	if err != nil {
		return "", "", err
	}

	if request == nil || !Owned(request, incident) {
		return StateNotFound, fmt.Sprintf("The ValidationRequest %s is gone", name), nil
	}

	switch request.Status.Phase {
	case v1alpha1.ValidationPhaseSucceeded:
		if skipped := request.Status.Skipped; skipped != nil && len(skipped.Nodes) > 0 {
			return StateFailed, fmt.Sprintf("The ValidationRequest %s did not test the node: it no longer exists",
				name), nil
		}

		return StateSucceeded, "", nil
	case v1alpha1.ValidationPhaseFailed:
		return StateFailed, failureMessage(request), nil
	default:
		return StateInProgress, "", nil
	}
}

// Get returns the ValidationRequest named name, or nil when there is none. It reads the cache, and confirms a missing
// request with the API server, because the cache can lag a request that the last pass created.
func (c *Client) Get(ctx context.Context, name string) (*v1alpha1.ValidationRequest, error) {
	request := &v1alpha1.ValidationRequest{}

	err := c.client.Get(ctx, client.ObjectKey{Name: name}, request)
	if apierrors.IsNotFound(err) {
		err = c.reader.Get(ctx, client.ObjectKey{Name: name}, request)
	}

	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to get ValidationRequest %s: %w", name, err)
	}

	return request, nil
}

// Delete deletes the ValidationRequest named name when incident controls it, as the garbage collector deletes the
// ValidationRequest of a deleted Node in NVSentinel: the request must not test a new Node with the name of the node.
// deleted reports whether the call deleted a request, and gone whether no request of incident has the name after the
// call. A request that another object controls is left as it is.
func (c *Client) Delete(ctx context.Context, incident *v1alpha1.Incident, name string) (deleted, gone bool,
	err error) {
	request, err := c.Get(ctx, name)
	if err != nil {
		return false, false, err
	}

	if request == nil || request.DeletionTimestamp != nil {
		return false, true, nil
	}

	if !Owned(request, incident) {
		return false, false, nil
	}

	err = c.client.Delete(ctx, request, client.Preconditions{UID: &request.UID})
	if apierrors.IsNotFound(err) {
		return false, true, nil
	}

	if err != nil {
		return false, false, fmt.Errorf("failed to delete ValidationRequest %s: %w", name, err)
	}

	return true, true, nil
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

// Owned reports whether incident controls request.
func Owned(request *v1alpha1.ValidationRequest, incident *v1alpha1.Incident) bool {
	ref := metav1.GetControllerOfNoCopy(request)

	return ref != nil && ref.UID == incident.UID
}
