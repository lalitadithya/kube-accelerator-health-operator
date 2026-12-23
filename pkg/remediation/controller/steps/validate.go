package steps

import (
	"context"
	"errors"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/validationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Validate is the Validate of a rung: it creates the ValidationRequest of the rung, and follows it to its end.
type Validate struct {
	// Client reads the ValidationRequests from the cache.
	Client client.Client
	// Requests creates the ValidationRequests.
	Requests *validationrequests.Client
	// Incident is the Incident that controls the request, and whose failure a pass needs resolved.
	Incident *v1alpha1.Incident
	// Type is the type of the failure of the plan.
	Type v1alpha1.IncidentType
	// Entity is the entity that the request tests.
	Entity v1alpha1.EntitySelector
	// Name is the name of the ValidationRequest: the name of the RemediationRequest of the rung.
	Name string
	// Tests are the tests of the request: the tests of the rule, then the tests of the impacts of the entity.
	Tests []string
}

// Execute creates the ValidationRequest of the rung when it does not exist, and returns the state of the validation.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.createValidationRequestIfRequested
func (s *Validate) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(ctx, "remediation.validate", requestKey.String(s.Name),
		attribute.Int("remediation.tests", len(s.Tests)))
	defer endSpan(span, &result, &err)

	validation := &v1alpha1.ValidationRequest{}

	err = s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, validation)

	switch {
	case apierrors.IsNotFound(err) && len(s.Tests) == 0:
		return s.passed(), nil
	case apierrors.IsNotFound(err) && len(s.Tests) > MaxTests:
		return Result{State: Failed, Message: fmt.Sprintf("%s has %d validation tests from its rule and its "+
			"impacts: a ValidationRequest runs at most %d", entityName(s.Entity), len(s.Tests), MaxTests)}, nil
	case apierrors.IsNotFound(err):
		validation, err = s.Requests.Create(ctx, s.Incident, s.Name,
			validationTarget(v1alpha1.NodeName(&s.Incident.Spec), s.Entity), s.Tests)
	case err == nil && !metav1.IsControlledBy(validation, s.Incident):
		err = kubeclient.OwnerError(validation, s.Incident)
	}

	if errors.Is(err, kubeclient.ErrOtherOwner) {
		return Result{State: Failed, Message: "Cannot validate " + entityName(s.Entity) + ": " + err.Error()}, nil
	}

	if err != nil {
		return Result{}, fmt.Errorf("failed to find the ValidationRequest %s: %w", s.Name, err)
	}

	return s.follow(validation), nil
}

// follow returns the state of the ValidationRequest of the rung: a pass counts while the failure stays resolved.
// NVSentinel: fault-remediation/pkg/crstatus/checker.go: CRStatusChecker.GetCRState
func (s *Validate) follow(validation *v1alpha1.ValidationRequest) Result {
	if validation.DeletionTimestamp != nil {
		return Result{State: Running, Message: "Validate: waiting for the old ValidationRequest " + s.Name + " of " +
			entityName(s.Entity) + " to go"}
	}

	state, message := validationrequests.StateOf(validation)

	switch state {
	case validationrequests.StateSucceeded:
		return s.passed()
	case validationrequests.StateFailed:
		return Result{State: Failed, Message: message}
	case validationrequests.StateInProgress:
	}

	return Result{State: Running, Message: "Validate: waiting for the ValidationRequest " + s.Name + " of " +
		entityName(s.Entity)}
}

// passed returns the result of a passed validation: a success while the failure of the entity stays resolved.
func (s *Validate) passed() Result {
	if failureOpen(&s.Incident.Spec, s.Type, s.Entity) {
		return Result{State: Failed, Message: fmt.Sprintf("The failure of %s opened again after the validation of "+
			"the RemediationRequest %s", entityName(s.Entity), s.Name)}
	}

	return Result{State: Succeeded}
}

// Cancel reports whether the rung can stop: its ValidationRequest is not active.
func (s *Validate) Cancel(ctx context.Context) (bool, error) {
	active, err := s.IsActive(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to check the ValidationRequest %s: %w", s.Name, err)
	}

	return !active, nil
}

// IsActive reports whether the ValidationRequest of the rung runs: in progress, or in deletion.
func (s *Validate) IsActive(ctx context.Context) (bool, error) {
	validation := &v1alpha1.ValidationRequest{}

	err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, validation)

	switch {
	case apierrors.IsNotFound(err):
		return false, nil
	case err != nil:
		return false, fmt.Errorf("failed to read the ValidationRequest %s: %w", s.Name, err)
	case !metav1.IsControlledBy(validation, s.Incident):
		return false, nil
	case validation.DeletionTimestamp != nil:
		return true, nil
	}

	state, _ := validationrequests.StateOf(validation)

	return state == validationrequests.StateInProgress, nil
}

// validationTarget returns the target of the ValidationRequest of entity: node, or the device of node.
func validationTarget(node string, entity v1alpha1.EntitySelector) v1alpha1.ValidationTarget {
	if entity.Kind == v1alpha1.EntityKindNode {
		return v1alpha1.ValidationTarget{Name: node}
	}

	return v1alpha1.ValidationTarget{Name: node, Device: &entity}
}
