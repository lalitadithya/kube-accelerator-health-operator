package steps

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Remediate is the Remediate of a rung: it creates the RemediationRequest of its action, and follows it to its end.
type Remediate struct {
	// Client reads the RemediationRequests from the cache.
	Client client.Client
	// Requests creates the RemediationRequests.
	Requests *remediationrequests.Client
	// Incident is the Incident that controls the request.
	Incident *v1alpha1.Incident
	// Entity is the entity that the action acts on.
	Entity v1alpha1.EntitySelector
	// Action is the recovery action of the rung.
	Action string
	// Name is the name of the RemediationRequest of the rung.
	Name string
	// Parameters are the parameters of the request.
	Parameters map[string]string
}

// Execute creates the RemediationRequest of the rung when it does not exist, and returns the state of the request.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (s *Remediate) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(ctx, "remediation.remediate", actionKey.String(s.Action), requestKey.String(s.Name))
	defer endSpan(span, &result, &err)

	request, err := s.find(ctx)

	switch {
	case errors.Is(err, kubeclient.ErrOtherOwner):
		return Result{State: Failed, Message: "Cannot remediate " + entityName(s.Entity) + ": " + err.Error()}, nil
	case err != nil:
		return Result{}, fmt.Errorf("failed to find the RemediationRequest of %s: %w", s.Action, err)
	case request.DeletionTimestamp != nil:
		return Result{State: Running, Message: "Remediate: waiting for the old RemediationRequest " + s.Name +
			" of " + entityName(s.Entity) + " to go"}, nil
	}

	state, condition := remediationrequests.State(request)

	switch state {
	case remediationrequests.CRStateSucceeded:
		return Result{State: Succeeded}, nil
	case remediationrequests.CRStateFailed, remediationrequests.CRStateRefused:
		return Result{State: Failed, Message: endMessage(s.Name, state, condition)}, nil
	case remediationrequests.CRStateInProgress:
	}

	return Result{State: Running, Message: "Remediate: waiting for the RemediationRequest " + s.Name + " of " +
		entityName(s.Entity)}, nil
}

// find returns the RemediationRequest of the rung that the Incident controls, after its create when it does not exist.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (s *Remediate) find(ctx context.Context) (*v1alpha1.RemediationRequest, error) {
	request := &v1alpha1.RemediationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, request)

	switch {
	case apierrors.IsNotFound(err):
		created, err := s.Requests.Create(ctx, s.Incident, s.Entity, s.Action, maps.Clone(s.Parameters))
		if err != nil {
			return nil, fmt.Errorf("failed to create the RemediationRequest %s: %w", s.Name, err)
		}

		return created, nil
	case err != nil:
		return nil, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	case !metav1.IsControlledBy(request, s.Incident):
		return nil, fmt.Errorf("failed to adopt the RemediationRequest %s: %w", s.Name,
			kubeclient.OwnerError(request, s.Incident))
	}

	return request, nil
}

// Cancel reports whether the rung can stop: its RemediationRequest is not active.
func (s *Remediate) Cancel(ctx context.Context) (bool, error) {
	active, err := s.IsActive(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to check the RemediationRequest %s: %w", s.Name, err)
	}

	return !active, nil
}

// IsActive reports whether the RemediationRequest of the rung runs: in progress, or in deletion.
func (s *Remediate) IsActive(ctx context.Context) (bool, error) {
	request := &v1alpha1.RemediationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, request)

	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	case !metav1.IsControlledBy(request, s.Incident):
		return false, nil
	case request.DeletionTimestamp != nil:
		return true, nil
	}

	state, _ := remediationrequests.State(request)

	return state == remediationrequests.CRStateInProgress, nil
}

// endMessage describes a RemediationRequest named name that ended with no success, with the message of its plugin.
func endMessage(name string, state remediationrequests.CRState, condition *metav1.Condition) string {
	detail := ""
	if condition != nil {
		detail = ": " + cmp.Or(condition.Message, condition.Reason)
	}

	if state == remediationrequests.CRStateRefused {
		return fmt.Sprintf("The RemediationRequest %s was refused%s", name, detail)
	}

	return fmt.Sprintf("The RemediationRequest %s failed%s", name, detail)
}
