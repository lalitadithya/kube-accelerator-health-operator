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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/remediationrequests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// CoolOff is the CoolOff of a rung: it judges whether the failure resolved after its RemediationRequest succeeded.
type CoolOff struct {
	// Client reads the RemediationRequest from the cache, and applies its condition CoolOff.
	Client client.Client
	// Clock gives the time of the cool-down.
	Clock clock.PassiveClock
	// CoolDown is the longest wait for the failure to resolve after the success of the request.
	CoolDown time.Duration
	// Incident is the Incident whose failure the step judges.
	Incident *v1alpha1.Incident
	// Type is the type of the failure of the plan.
	Type v1alpha1.IncidentType
	// Entity is the entity of the failure.
	Entity v1alpha1.EntitySelector
	// Name is the name of the RemediationRequest of the rung.
	Name string
}

// Execute returns the CoolOff that the RemediationRequest of the rung records, or judges it and records the result.
func (s *CoolOff) Execute(ctx context.Context) (result Result, err error) {
	ctx, span := tracing.Start(ctx, "remediation.cool_off", requestKey.String(s.Name))
	defer endSpan(span, &result, &err)

	request := &v1alpha1.RemediationRequest{}
	if err := s.Client.Get(ctx, client.ObjectKey{Name: s.Name}, request); err != nil {
		return Result{}, fmt.Errorf("failed to read the RemediationRequest %s: %w", s.Name, err)
	}

	if recorded := meta.FindStatusCondition(request.Status.Conditions, v1alpha1.ConditionCoolOff); recorded != nil {
		switch recorded.Status {
		case metav1.ConditionTrue:
			return Result{State: Succeeded}, nil
		case metav1.ConditionFalse:
			return Result{State: Failed, Message: recorded.Message}, nil
		case metav1.ConditionUnknown:
		}

		return Result{}, fmt.Errorf("the condition CoolOff of the RemediationRequest %s has the status %s, which "+
			"the remediation does not know", s.Name, recorded.Status)
	}

	state, success := remediationrequests.State(request)
	if state != remediationrequests.CRStateSucceeded {
		return Result{}, fmt.Errorf("the RemediationRequest %s did not succeed, so its cool-down has no start", s.Name)
	}

	if !failureOpen(&s.Incident.Spec, s.Type, s.Entity) {
		return s.record(ctx, request, true)
	}

	deadline := success.LastTransitionTime.Add(s.CoolDown)

	if now := s.Clock.Now(); now.Before(deadline) {
		return Result{State: Running, RequeueAfter: deadline.Sub(now), Message: fmt.Sprintf("CoolOff: waiting up to "+
			"%s for the failure of %s to resolve after the RemediationRequest %s", s.CoolDown, entityName(s.Entity),
			s.Name)}, nil
	}

	return s.record(ctx, request, false)
}

// record applies the judged CoolOff to request, and returns the result of the step.
func (s *CoolOff) record(ctx context.Context, request *v1alpha1.RemediationRequest, resolved bool) (Result, error) {
	condition := metav1.Condition{Type: v1alpha1.ConditionCoolOff, Status: metav1.ConditionTrue,
		Reason: v1alpha1.ReasonCoolOffSuccess, LastTransitionTime: metav1.NewTime(s.Clock.Now()),
		Message: fmt.Sprintf("The failure of %s resolved in the cool-down of %s after the RemediationRequest %s",
			entityName(s.Entity), s.CoolDown, s.Name)}
	result := Result{State: Succeeded}

	if !resolved {
		condition.Status, condition.Reason = metav1.ConditionFalse, v1alpha1.ReasonCoolOffFailure
		condition.Message = fmt.Sprintf("The failure of %s stayed open for the cool-down of %s after the "+
			"RemediationRequest %s", entityName(s.Entity), s.CoolDown, s.Name)
		result = Result{State: Failed, Message: condition.Message}
	}

	if _, err := kubeclient.ApplyStatus(ctx, s.Client, request, &v1alpha1.RemediationRequestStatus{
		Conditions: []metav1.Condition{condition}}, fieldManager, true); err != nil {
		return Result{}, fmt.Errorf("failed to record the CoolOff of the RemediationRequest %s: %w", s.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Recorded the CoolOff of the RemediationRequest", "node",
		v1alpha1.NodeName(&s.Incident.Spec), "request", s.Name, "reason", condition.Reason)

	return result, nil
}

// Cancel reports that a CoolOff can stop at any time.
func (s *CoolOff) Cancel(context.Context) (bool, error) {
	return true, nil
}

// IsActive reports that a CoolOff is never active: a CoolOff waits for no request of its own.
func (s *CoolOff) IsActive(context.Context) (bool, error) {
	return false, nil
}
