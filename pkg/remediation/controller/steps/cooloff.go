package steps

import (
	"context"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// CoolOff is the CoolOff of a recovery step: it judges whether the impacts resolved after its RemediationRequest.
type CoolOff struct {
	// Client reads the RemediationRequest from the cache, and applies its condition CoolOff.
	Client client.Client
	// Clock gives the time of the cool-down.
	Clock clock.PassiveClock
	// CoolDown is the longest wait for the impacts of the entity to resolve after the success of the request.
	CoolDown time.Duration
	// Incident is the Incident whose impacts the step judges.
	Incident *incidentv1alpha1.Incident
	// Type is the type of the entry of the plan.
	Type incidentv1alpha1.IncidentType
	// Entity is the entity that the step judges.
	Entity incidentv1alpha1.EntitySelector
	// Name is the name of the RemediationRequest of the recovery step.
	Name string
}

// Execute returns the CoolOff that the RemediationRequest of the recovery step records, or judges and records it.
func (s *CoolOff) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(ctx, "remediation.cool_off", requestKey.String(s.Name))
	defer endSpan(span, &result, &err)

	remediationRequest := &incidentv1alpha1.RemediationRequest{}
	if err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, remediationRequest); err != nil {
		return Result{}, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	}

	recorded := meta.FindStatusCondition(remediationRequest.Status.Conditions, incidentv1alpha1.ConditionCoolOff)
	if recorded != nil {
		switch recorded.Status {
		case metav1.ConditionTrue:
			return Result{State: Succeeded}, nil
		case metav1.ConditionFalse:
			return Result{State: Failed, Message: recorded.Message}, nil
		case metav1.ConditionUnknown:
		}

		return Result{}, fmt.Errorf(
			"the condition CoolOff of the RemediationRequest %s has the unknown status %s",
			s.Name,
			recorded.Status,
		)
	}

	state, succeededCondition := remediationrequests.StateOf(remediationRequest)
	if state != sharedtypes.RequestStateSucceeded {
		return Result{}, fmt.Errorf("the RemediationRequest %s did not succeed, so its cool-down has no start", s.Name)
	}

	if !impactUnresolved(&s.Incident.Spec, s.Type, s.Entity) {
		return s.record(ctx, remediationRequest, true)
	}

	deadline := succeededCondition.LastTransitionTime.Add(s.CoolDown)

	if now := s.Clock.Now(); now.Before(deadline) {
		return Result{
			State:        Running,
			RequeueAfter: deadline.Sub(now),
			Message: fmt.Sprintf(
				"CoolOff: waiting up to %s for the impacts of %s to resolve after the RemediationRequest %s",
				s.CoolDown,
				entityName(s.Entity),
				s.Name,
			),
		}, nil
	}

	return s.record(ctx, remediationRequest, false)
}

// record applies the judged CoolOff to remediationRequest, and returns the result of the step.
func (s *CoolOff) record(
	ctx context.Context,
	remediationRequest *incidentv1alpha1.RemediationRequest,
	resolved bool,
) (Result, error) {
	logger := klog.FromContext(ctx)

	condition := metav1.Condition{
		Type:               incidentv1alpha1.ConditionCoolOff,
		Status:             metav1.ConditionTrue,
		Reason:             incidentv1alpha1.ReasonCoolOffSuccess,
		LastTransitionTime: metav1.NewTime(s.Clock.Now()),
		Message: fmt.Sprintf(
			"The impacts of %s resolved in the cool-down of %s after the RemediationRequest %s",
			entityName(s.Entity),
			s.CoolDown,
			s.Name,
		),
	}
	result := Result{State: Succeeded}

	if !resolved {
		condition.Status, condition.Reason = metav1.ConditionFalse, incidentv1alpha1.ReasonCoolOffFailure
		condition.Message = fmt.Sprintf(
			"The impacts of %s stayed unresolved for the cool-down of %s after the RemediationRequest %s",
			entityName(s.Entity),
			s.CoolDown,
			s.Name,
		)
		result = Result{State: Failed, Message: condition.Message}
	}

	status := &incidentv1alpha1.RemediationRequestStatus{Conditions: []metav1.Condition{condition}}

	_, err := kubeclient.ApplyStatus(ctx, s.Client, remediationRequest, status, sharedtypes.RemediationController, true)
	if err != nil {
		return Result{}, fmt.Errorf("failed to record the CoolOff of the RemediationRequest %s: %w", s.Name, err)
	}

	logger.V(2).Info("Recorded the CoolOff of the RemediationRequest",
		"node", s.Incident.Spec.NodeMeta.Name,
		"remediationRequest", s.Name,
		"reason", condition.Reason)

	return result, nil
}

// Cancel reports that a CoolOff can stop at any time.
func (s *CoolOff) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsRunning reports that a CoolOff never runs: a CoolOff waits for no request of its own.
func (s *CoolOff) IsRunning(context.Context) (bool, error) {
	return false, nil
}
