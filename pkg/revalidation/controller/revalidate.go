package controller

// This file validates a node after its failures are resolved: the Revalidate step of the design document. It ports the
// post-remediation validation of fault-quarantine: triggerValidationOnUnquarantine and
// createValidationRequestIfRequested. The revalidation section keeps the tests, in place of the validation annotation
// of the Node. The section and the condition Revalidated record the ValidationRequest and its outcome. Then the
// quarantine stage, not the lifecycle stage, lifts the quarantine (see release.go of the quarantine controller).

import (
	"context"
	"fmt"
	"strings"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// waitRequeue is the delay before the next pass when the stage waits for the name of its request. It is
// defaultInProgressRequeueDelay of fault-remediation.
const waitRequeue = 30 * time.Second

// lowPriority is the queue priority of a pass that waits, so the nodes that need a decision come first.
var lowPriority = handler.LowPriority

// revalidateNode runs one pass of the stage for the node of an Incident. The stage acts only while the quarantine holds
// the node, also while its release waits for the validation (Paused). The end of the quarantine cancels a revalidation
// in progress (see cancel.go). While a failure is open, the stage keeps the tests of the failures (see tests.go). After
// the failures are resolved, it waits until the remediation stage ends or cancels a remediation in progress. Then step
// 5 validates the node. A pass writes the status at most once, at its end.
func (r *Reconciler) revalidateNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	conditions := incident.Status.Conditions
	if !v1alpha1.QuarantineHolds(conditions) {
		return reconcile.Result{}, r.cancelRevalidation(ctx, incident)
	}

	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return reconcile.Result{}, r.recordTests(ctx, incident)
	}

	// The record of the remediation stage queues the Incident again.
	switch v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated) {
	case v1alpha1.ReasonPending, v1alpha1.ReasonInProgress:
		return reconcile.Result{}, nil
	}

	return r.revalidate(ctx, incident)
}

// revalidate is step 5: it validates a node whose failures are resolved. The condition Revalidated is the state of the
// revalidation. A revalidation that ended is final: the stages run only the first step of the recovery ladder yet, so
// a failed revalidation does not start the next step.
func (r *Reconciler) revalidate(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	current := incident.Status.Revalidation

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) {
	case "", v1alpha1.ReasonCancelled:
		// A revalidation that the end of an earlier quarantine cancelled runs again.
		return r.createValidationRequestIfRequested(ctx, incident)
	case v1alpha1.ReasonInProgress:
		// The create writes the section with the condition, so a condition with no request needs the create.
		if current == nil || current.Request == "" {
			return r.createValidationRequestIfRequested(ctx, incident)
		}

		return r.advanceRevalidation(ctx, incident, current)
	default:
		return reconcile.Result{}, nil // the revalidation ended
	}
}

// createValidationRequestIfRequested creates the ValidationRequest with the tests that the stage kept, and records
// Revalidated InProgress with the creation time of the request. It creates the first request of a revalidation, and a
// request that is gone again. A node with no test, or with no full drain, gets no request, as in
// FetchValidationTestsFromQuarantineSession of fault-quarantine. The pass then records Stopped, and the quarantine
// stage releases the node. Before the create, [stage.RecheckBeforeCreate] checks the Incident again: the design
// document validates only a quarantined node.
func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, incident *v1alpha1.Incident) (
	reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	var tests []string
	if revalidation := incident.Status.Revalidation; revalidation != nil {
		tests = revalidation.Tests
	}

	if len(tests) == 0 {
		logger.V(2).Info("No rule set with tests matched a failure of the node: it gets no validation",
			"node", incident.Name)

		return reconcile.Result{}, r.store.RecordRevalidation(ctx, incident, nil, revalidatedCondition(incident,
			metav1.ConditionFalse, v1alpha1.ReasonStopped, "No rule of the RemediationPolicies with tests matched a "+
				"failure of the quarantine: the node gets no validation"))
	}

	if !v1alpha1.FullDrain(&incident.Status) {
		message := "The drain of the node did not complete: it gets no validation"
		if drain := incident.Status.Drain; drain != nil && len(drain.Devices) > 0 {
			message = "The drain moved only the pods of " + drainedDevices(drain) + ": the node gets no validation"
		}

		logger.V(2).Info("The node had no full drain: it gets no validation", "node", incident.Name)

		return reconcile.Result{}, r.store.RecordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{Tests: tests},
			revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, message))
	}

	if create, err := stage.RecheckBeforeCreate(ctx, r.store, incident, "ValidationRequest"); !create || err != nil {
		return reconcile.Result{}, err
	}

	request, err := r.validations.Create(ctx, incident, requests.Name(incident.Name), tests)
	if kubeclient.IsCollision(err) {
		logger.Error(err, "The revalidation waits for the name of its ValidationRequest", "node", incident.Name)

		return waitResult(), nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to create the ValidationRequest of node %s: %w", incident.Name,
			err)
	}

	logger.Info("Created ValidationRequest", "node", incident.Name, "request", request.Name, "tests", tests)

	return reconcile.Result{}, r.store.RecordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{
		Request:   request.Name,
		Tests:     tests,
		StartTime: new(request.CreationTimestamp),
	}, revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", request.Name,
			strings.Join(tests, ", "))))
}

// advanceRevalidation reads the ValidationRequest of a revalidation in progress, and records its end. A request that
// is gone runs again: the stage creates it again with the same tests. The lifecycle-manager removes a deleted request
// from the validation session of the node instead. After a failure, the design document tries the next step of the
// recovery ladder, which the stages do not do yet.
func (r *Reconciler) advanceRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) (reconcile.Result, error) {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return reconcile.Result{}, err
	}

	var revalidated metav1.Condition

	switch state {
	case requests.StateInProgress:
		return reconcile.Result{}, nil
	case requests.StateNotFound:
		klog.FromContext(ctx).Info("The ValidationRequest of the revalidation in progress is gone: the stage "+
			"creates it again", "node", incident.Name, "request", current.Request)

		return r.createValidationRequestIfRequested(ctx, incident)
	case requests.StateSucceeded:
		revalidated = revalidatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The node passed %s in the ValidationRequest %s", strings.Join(current.Tests, ", "),
				current.Request))
	case requests.StateFailed:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, message)
	}

	klog.FromContext(ctx).V(2).Info("The ValidationRequest of a revalidation ended", "node", incident.Name,
		"request", current.Request, "requestState", state, "reason", revalidated.Reason)

	return reconcile.Result{}, r.store.RecordRevalidation(ctx, incident, current, revalidated)
}

// drainedDevices names the devices of a partial drain.
func drainedDevices(drain *v1alpha1.DrainStatus) string {
	names := make([]string, 0, len(drain.Devices))
	for _, device := range drain.Devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
}

// waitResult queues the Incident again after waitRequeue, behind the nodes that need a decision.
func waitResult() reconcile.Result {
	return reconcile.Result{RequeueAfter: waitRequeue, Priority: &lowPriority}
}

// revalidatedCondition returns the condition Revalidated of the Incident.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRevalidated, status, reason, message)
}
