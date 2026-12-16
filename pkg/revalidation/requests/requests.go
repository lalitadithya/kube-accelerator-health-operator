// Package requests creates the ValidationRequests of the revalidation stage, which test a node after its failures are
// resolved, and reads their state. It ports the validation package of fault-quarantine, for one kind of request that
// the core fills from the Incident, with no template.
package requests

import (
	"context"
	"fmt"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// State is the state of a ValidationRequest of a revalidation.
type State string

const (
	StateNotFound   State = "NotFound"
	StateInProgress State = "InProgress"
	StateSucceeded  State = "Succeeded"
	StateFailed     State = "Failed"
)

// maxReportedResults bounds the results that the message of a failed revalidation names.
const maxReportedResults = 5

// Client creates the ValidationRequests of the revalidations and reads them.
type Client struct {
	client client.Client // the client of the manager, which reads from the cache
	reader client.Reader // reads the API server
	scheme *runtime.Scheme
}

// NewClient returns a Client that reads and writes with c, the client of the manager. It reads the API server with
// reader where the cache can lag.
func NewClient(c client.Client, reader client.Reader, scheme *runtime.Scheme) *Client {
	return &Client{client: c, reader: reader, scheme: scheme}
}

// Name returns the name of the ValidationRequest that validates the node of the Incident named incident. It is the
// name of the RemediationRequest, as in the design document: a remediation and its revalidation are one attempt
// ([stage.RequestName]).
func Name(incident string) string {
	return stage.RequestName(incident)
}

// Create creates the ValidationRequest named name, which runs tests on the node of incident with the trigger
// Revalidation. It ports CreateValidationRequest of fault-quarantine. The Incident controls the request in place of
// the Node: the request goes with the Incident, and a change of the request queues the Incident. A request with the
// name that the Incident controls counts as created. When another object holds the name, Create returns an error that
// [kubeclient.IsCollision] reports.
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

	// The reference does not block the deletion of the Incident, so the controller needs no permission to update the
	// finalizers of the Incident.
	if err := controllerutil.SetControllerReference(incident, request, c.scheme,
		controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return nil, fmt.Errorf("failed to set the owner of ValidationRequest %s: %w", name, err)
	}

	if _, err := kubeclient.CreateOrAdopt(ctx, c.client, c.reader, incident, request); err != nil {
		return nil, err
	}

	return request, nil
}

// State returns the state of the ValidationRequest named name, with a message for a request that did not succeed. A
// request that does not exist, or that incident does not control, is StateNotFound. State returns any other read
// error, because the error says nothing about the request. A request that succeeded but skipped the node, because the
// node no longer exists, tested nothing: it gives StateFailed.
func (c *Client) State(ctx context.Context, incident *v1alpha1.Incident, name string) (State, string, error) {
	request, err := c.Get(ctx, name)
	if err != nil {
		return "", "", err
	}

	if request == nil || !metav1.IsControlledBy(request, incident) {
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
	case v1alpha1.ValidationPhasePending, v1alpha1.ValidationPhaseRunning:
		fallthrough
	default:
		// A request with no phase yet is in progress too.
		return StateInProgress, "", nil
	}
}

// Get returns the ValidationRequest named name, or nil when there is none. It reads the cache, then the API server
// when the cache does not have the request. The cache can lag a request that the last pass created.
func (c *Client) Get(ctx context.Context, name string) (*v1alpha1.ValidationRequest, error) {
	request := &v1alpha1.ValidationRequest{}

	found, err := kubeclient.GetCachedOrLive(ctx, c.client, c.reader, client.ObjectKey{Name: name}, request)
	if !found {
		return nil, err
	}

	return request, nil
}

// Delete deletes the ValidationRequest named name when incident controls it: the request must not test a new Node with
// the same name. In NVSentinel, the garbage collector deletes the ValidationRequest of a deleted Node. deleted and gone
// are as in [kubeclient.DeleteControlled].
func (c *Client) Delete(ctx context.Context, incident *v1alpha1.Incident, name string) (deleted, gone bool,
	err error) {
	return kubeclient.DeleteControlled(ctx, c.client, c.reader, incident,
		&v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: name}})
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
