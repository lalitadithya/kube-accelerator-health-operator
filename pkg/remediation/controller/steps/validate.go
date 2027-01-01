package steps

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Validate is the Validate of a recovery step: it creates the ValidationRequest of the step, and follows it to its end.
type Validate struct {
	// Client reads the ValidationRequests from the cache, and creates them.
	Client client.Client
	// APIReader reads the ValidationRequest from the API server when a cancel does not find it in the cache.
	APIReader client.Reader
	// Incident is the Incident that controls the request, and whose impacts a pass needs resolved.
	Incident *incidentv1alpha1.Incident
	// Type is the type of the entry of the plan.
	Type incidentv1alpha1.IncidentType
	// Entity is the entity that the request tests.
	Entity incidentv1alpha1.EntitySelector
	// Name is the name of the ValidationRequest: the name of the RemediationRequest of the recovery step.
	Name string
	// Tests are the tests of the request: the tests of the rule, then the tests of the impacts of the entity.
	Tests []string
}

// Execute creates the ValidationRequest of the recovery step when it does not exist, and returns its state.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.createValidationRequestIfRequested
func (s *Validate) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(
		ctx,
		"remediation.validate",
		requestKey.String(s.Name),
		attribute.Int("remediation.tests", len(s.Tests)),
	)
	defer endSpan(span, &result, &err)

	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err = s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, validationRequest)
	if err != nil {
		switch {
		case apierrors.IsNotFound(err) && len(s.Tests) == 0:
			return s.passed(), nil
		case apierrors.IsNotFound(err) && len(s.Tests) > MaxTests:
			return Result{
				State: Failed,
				Message: fmt.Sprintf(
					"%s has %d validation tests from its rule and its impacts: a ValidationRequest runs at most %d",
					entityName(s.Entity),
					len(s.Tests),
					MaxTests,
				),
			}, nil
		case apierrors.IsNotFound(err):
			validationRequest, err = validationrequests.Create(
				ctx,
				s.Client,
				s.Incident,
				s.Name,
				validationTarget(s.Incident.Spec.NodeMeta.Name, s.Entity),
				s.Tests,
			)
		}
	} else if !metav1.IsControlledBy(validationRequest, s.Incident) {
		err = kubeclient.OwnerError(validationRequest, s.Incident)
	}

	if err != nil {
		return Result{}, fmt.Errorf("failed to find the ValidationRequest %s: %w", s.Name, err)
	}

	return s.follow(validationRequest), nil
}

// follow returns the state of the ValidationRequest of the step: a pass counts while the impacts stay resolved.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (s *Validate) follow(validationRequest *incidentv1alpha1.ValidationRequest) Result {
	if validationRequest.DeletionTimestamp != nil {
		return Result{
			State:   Running,
			Message: "Validate: waiting for the old ValidationRequest " + s.Name + " of " + entityName(s.Entity) + " to go",
		}
	}

	state, message := validationrequests.StateOf(validationRequest)

	switch state {
	case sharedtypes.RequestStateSucceeded:
		return s.passed()
	case sharedtypes.RequestStateFailed:
		return Result{State: Failed, Message: message}
	case sharedtypes.RequestStateInProgress:
	}

	return Result{
		State:   Running,
		Message: "Validate: waiting for the ValidationRequest " + s.Name + " of " + entityName(s.Entity),
	}
}

// passed returns the result of a passed validation: a success while the impacts of the entity stay resolved.
func (s *Validate) passed() Result {
	if impactUnresolved(&s.Incident.Spec, s.Type, s.Entity) {
		return Result{
			State: Failed,
			Message: fmt.Sprintf(
				"An impact of %s was unresolved again after the validation of the RemediationRequest %s",
				entityName(s.Entity),
				s.Name,
			),
		}
	}

	return Result{State: Succeeded}
}

// Cancel reports whether the step can stop: its ValidationRequest does not run, also when the cache misses it.
func (s *Validate) Cancel(ctx context.Context) (bool, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}
	key := client.ObjectKey{Name: s.Name}

	exists, err := kubeclient.GetCachedOrLive(ctx, s.Client, s.APIReader, key, validationRequest)
	if err != nil {
		return false, fmt.Errorf("failed to check the ValidationRequest %s: %w", s.Name, err)
	}

	return !exists || !s.runs(validationRequest), nil
}

// IsRunning reports whether the ValidationRequest of the step runs: in progress, or in deletion.
func (s *Validate) IsRunning(ctx context.Context) (bool, error) {
	validationRequest := &incidentv1alpha1.ValidationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, validationRequest)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}

		return false, fmt.Errorf("failed to read the ValidationRequest %s: %w", s.Name, err)
	}

	return s.runs(validationRequest), nil
}

// runs reports whether validationRequest runs for the Incident of the step: in progress, or in deletion.
func (s *Validate) runs(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	switch {
	case !metav1.IsControlledBy(validationRequest, s.Incident):
		return false
	case validationRequest.DeletionTimestamp != nil:
		return true
	}

	state, _ := validationrequests.StateOf(validationRequest)

	return state == sharedtypes.RequestStateInProgress
}

// validationTarget returns the target of the ValidationRequest of entity: node, or the device of node.
func validationTarget(nodeName string, entity incidentv1alpha1.EntitySelector) incidentv1alpha1.ValidationTarget {
	if entity.Kind == incidentv1alpha1.EntityKindNode {
		return incidentv1alpha1.ValidationTarget{Name: nodeName}
	}

	return incidentv1alpha1.ValidationTarget{Name: nodeName, Device: &entity}
}
