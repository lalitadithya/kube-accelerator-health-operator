package steps

import (
	"cmp"
	"context"
	"fmt"
	"maps"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Remediate is the Remediate of a recovery step: it creates the RemediationRequest of its action, and follows it.
type Remediate struct {
	// Client reads the RemediationRequests from the cache, and creates them.
	Client client.Client
	// APIReader reads the RemediationRequest from the API server when a cancel does not find it in the cache.
	APIReader client.Reader
	// Incident is the Incident that controls the request.
	Incident *incidentv1alpha1.Incident
	// Entity is the entity that the action acts on.
	Entity incidentv1alpha1.EntitySelector
	// Action is the recovery action of the recovery step.
	Action string
	// Name is the name of the RemediationRequest of the recovery step.
	Name string
	// Parameters are the parameters of the request.
	Parameters map[string]string
}

// Execute creates the RemediationRequest of the recovery step when it does not exist, and returns its state.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (s *Remediate) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(ctx, "remediation.remediate", actionKey.String(s.Action), requestKey.String(s.Name))
	defer endSpan(span, &result, &err)

	remediationRequest, err := s.find(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("failed to find the RemediationRequest of %s: %w", s.Action, err)
	}

	if remediationRequest.DeletionTimestamp != nil {
		return Result{
			State:   Running,
			Message: "Remediate: waiting for the old RemediationRequest " + s.Name + " of " + entityName(s.Entity) + " to go",
		}, nil
	}

	state, condition := remediationrequests.StateOf(remediationRequest)

	switch state {
	case sharedtypes.RequestStateSucceeded:
		return Result{State: Succeeded}, nil
	case sharedtypes.RequestStateFailed, remediationrequests.StateRefused:
		return Result{State: Failed, Message: endMessage(s.Name, state, condition)}, nil
	case sharedtypes.RequestStateInProgress:
	}

	return Result{
		State:   Running,
		Message: "Remediate: waiting for the RemediationRequest " + s.Name + " of " + entityName(s.Entity),
	}, nil
}

// find returns the RemediationRequest of the recovery step that the Incident controls, and creates it when absent.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (s *Remediate) find(ctx context.Context) (*incidentv1alpha1.RemediationRequest, error) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, remediationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			created, err := remediationrequests.Create(
				ctx,
				s.Client,
				s.Incident,
				s.Name,
				s.Entity,
				s.Action,
				maps.Clone(s.Parameters),
			)
			if err != nil {
				return nil, fmt.Errorf("failed to create the RemediationRequest %s: %w", s.Name, err)
			}

			return created, nil
		}

		return nil, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	}

	if !metav1.IsControlledBy(remediationRequest, s.Incident) {
		return nil, fmt.Errorf(
			"failed to adopt the RemediationRequest %s: %w",
			s.Name,
			kubeclient.OwnerError(remediationRequest, s.Incident),
		)
	}

	return remediationRequest, nil
}

// Cancel reports whether the step can stop: its RemediationRequest does not run, also when the cache misses it.
func (s *Remediate) Cancel(ctx context.Context) (bool, error) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}
	key := client.ObjectKey{Name: s.Name}

	exists, err := kubeclient.GetCachedOrLive(ctx, s.Client, s.APIReader, key, remediationRequest)
	if err != nil {
		return false, fmt.Errorf("failed to check the RemediationRequest %s: %w", s.Name, err)
	}

	return !exists || !s.runs(remediationRequest), nil
}

// IsRunning reports whether the RemediationRequest of the step runs: in progress, or in deletion.
func (s *Remediate) IsRunning(ctx context.Context) (bool, error) {
	remediationRequest := &incidentv1alpha1.RemediationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, remediationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return false, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	}

	return s.runs(remediationRequest), nil
}

// runs reports whether remediationRequest runs for the Incident of the step: in progress, or in deletion.
func (s *Remediate) runs(remediationRequest *incidentv1alpha1.RemediationRequest) bool {
	switch {
	case !metav1.IsControlledBy(remediationRequest, s.Incident):
		return false
	case remediationRequest.DeletionTimestamp != nil:
		return true
	}

	state, _ := remediationrequests.StateOf(remediationRequest)

	return state == sharedtypes.RequestStateInProgress
}

// endMessage describes a RemediationRequest named name that ended with no success, with the message of its plugin.
func endMessage(name string, state sharedtypes.RequestState, condition *metav1.Condition) string {
	detail := ""
	if condition != nil {
		detail = ": " + cmp.Or(condition.Message, condition.Reason)
	}

	if state == remediationrequests.StateRefused {
		return fmt.Sprintf("The RemediationRequest %s was refused%s", name, detail)
	}

	return fmt.Sprintf("The RemediationRequest %s failed%s", name, detail)
}
