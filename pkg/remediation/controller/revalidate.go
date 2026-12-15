package controller

// This file is the validation of a node after its remediation, the Revalidate step of the design document. It is the
// post-remediation validation of the fault-quarantine of NVSentinel (triggerValidationOnUnquarantine and
// createValidationRequestIfRequested in reconciler.go). fault-quarantine creates the ValidationRequest when the
// quarantine session of the node ends after a full drain, with the tests of the validation rule sets that the events
// of the session matched. The design document revalidates the node when its remediation attempt succeeds, or when its
// failures resolve after a remediation outside the pipeline, with the tests of the rule of the RemediationPolicies that
// decided the remediation. The revalidation section of the status of the Incident replaces the validation annotation
// of the Node, and the condition Revalidated reports the validation. The quarantine stage, not the lifecycle stage,
// then lifts the quarantine (see release.go of the quarantine controller).

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// revalidate is step 5: the revalidation of a node whose remediation succeeded, or whose failures resolved after a
// remediation that failed or that a rule stopped, as the design document revalidates a node after a remediation
// outside the pipeline. The condition Revalidated is the state of the revalidation. A node with no condition gets its
// ValidationRequest, and a revalidation in progress reads its request. A revalidation that ended is final: the stage
// runs only the first step of the recovery ladder yet, so a failed revalidation does not start the next step. The
// quarantine stage releases the node of a resolved Incident after its revalidation succeeded.
func (r *Reconciler) revalidate(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (reconcile.Result, error) {
	current := incident.Status.Revalidation

	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRevalidated) {
	case "", v1alpha1.ReasonCancelled:
		// A revalidation that the end of an earlier quarantine cancelled runs again.
		return r.createValidationRequestIfRequested(ctx, incident, remediation)
	case v1alpha1.ReasonInProgress:
		// The create records the section with the condition, in one write.
		if current == nil {
			return r.createValidationRequestIfRequested(ctx, incident, remediation)
		}

		return reconcile.Result{}, r.advanceRevalidation(ctx, incident, current)
	default:
		return reconcile.Result{}, nil // the revalidation ended
	}
}

// createValidationRequestIfRequested creates the ValidationRequest of the revalidation when the rule set that decided
// the remediation names tests (createValidationRequestIfRequested of fault-quarantine), and records it with the
// condition Revalidated InProgress in the one write of the pass. A rule set with no test gives no request, as
// fault-quarantine creates no ValidationRequest for a session with no test: the revalidation succeeds at once, with
// the condition Revalidated True and no section, so that the pipeline of the node ends as after a validation that
// passed. The remediation of a device, such as the reset of a GPU, needs no revalidation: it succeeds at once too. A
// recorded rule set that the RemediationPolicies no longer have waits, as a Pending remediation does.
// recheckBeforeCreate reads the Incident again before the create, as before the create of a RemediationRequest: a
// node whose quarantine ended is not tested, because the design document runs a revalidation on a quarantined node
// only.
func (r *Reconciler) createValidationRequestIfRequested(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	if target := remediationTarget(incident, remediation); target.Kind != v1alpha1.EntityKindNode {
		logger.V(2).Info("The remediation of a device needs no revalidation", "node", incident.Name,
			"kind", target.Kind, "device", target.Match)

		return reconcile.Result{}, r.recordRevalidation(ctx, incident, nil, revalidatedCondition(incident,
			metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The remediation of the device %s %s needs no revalidation", target.Kind, target.Match)))
	}

	// A remediation that no rule set decided, because no rule set matched, has no test.
	var ruleTests []v1alpha1.ValidationTestReference

	if remediation.RuleSet != "" {
		var ok bool
		if ruleTests, ok = r.policies.Tests(remediation.RuleSet); !ok {
			logger.Error(nil, "Recorded rule set is not in the RemediationPolicies", "node", incident.Name,
				"ruleSet", remediation.RuleSet)

			return waitResult(), nil
		}
	}

	tests := revalidation.Tests(ruleTests)
	if len(tests) == 0 {
		logger.V(2).Info("The rule set names no test: the revalidation succeeds with no ValidationRequest",
			"node", incident.Name, "ruleSet", remediation.RuleSet)

		return reconcile.Result{}, r.recordRevalidation(ctx, incident, nil, revalidatedCondition(incident,
			metav1.ConditionTrue, v1alpha1.ReasonSucceeded, noTestMessage(remediation)))
	}

	if create, err := r.recheckBeforeCreate(ctx, incident, "ValidationRequest"); !create || err != nil {
		return reconcile.Result{}, err
	}

	request, err := r.validations.Create(ctx, incident, revalidation.Name(incident.Name), tests)
	if errors.Is(err, revalidation.ErrRequestOwnerMismatch) {
		logger.Error(err, "The revalidation waits for the name of its ValidationRequest", "node", incident.Name)

		return waitResult(), nil
	}

	if err != nil {
		return reconcile.Result{}, fmt.Errorf("failed to create the ValidationRequest of node %s: %w", incident.Name,
			err)
	}

	logger.Info("Created ValidationRequest", "node", incident.Name, "request", request.Name, "tests", tests)

	return reconcile.Result{}, r.recordRevalidation(ctx, incident, &v1alpha1.RevalidationStatus{
		Request:   request.Name,
		Tests:     tests,
		StartTime: new(request.CreationTimestamp),
	}, revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress,
		fmt.Sprintf("Waiting for the ValidationRequest %s to run %s on the node", request.Name,
			strings.Join(tests, ", "))))
}

// advanceRevalidation reads the ValidationRequest of a revalidation in progress, as advanceRunning reads the
// RemediationRequest of a remediation in progress. A request in progress waits: its next change queues the node. A
// request that succeeded gives the condition Revalidated True. A request that failed, or that is gone, gives the
// condition Revalidated False with the reason Failed. The design document then tries the next step of the recovery
// ladder, and lifts the quarantine after a pass: neither is in the stages yet, so the node stays quarantined.
func (r *Reconciler) advanceRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	current *v1alpha1.RevalidationStatus) error {
	state, message, err := r.validations.State(ctx, incident, current.Request)
	if err != nil {
		return err
	}

	var revalidated metav1.Condition

	switch state {
	case revalidation.StateInProgress:
		return nil
	case revalidation.StateSucceeded:
		revalidated = revalidatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("The node passed %s in the ValidationRequest %s", strings.Join(current.Tests, ", "),
				current.Request))
	case revalidation.StateFailed, revalidation.StateNotFound:
		revalidated = revalidatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, message)
	}

	klog.FromContext(ctx).V(2).Info("The ValidationRequest of a revalidation ended", "node", incident.Name,
		"request", current.Request, "requestState", state, "reason", revalidated.Reason)

	return r.recordRevalidation(ctx, incident, current, revalidated)
}

// noTestMessage describes a revalidation with no test.
func noTestMessage(remediation *v1alpha1.RemediationStatus) string {
	if remediation.RuleSet == "" {
		return "No rule set of the RemediationPolicies matched the failures of the node: it needs no validation"
	}

	return fmt.Sprintf("The rule set %s names no test: the node needs no validation", remediation.RuleSet)
}

// recordRevalidation writes the revalidation section of the Incident and the condition Revalidated, in the one write
// of the pass.
func (r *Reconciler) recordRevalidation(ctx context.Context, incident *v1alpha1.Incident,
	rec *v1alpha1.RevalidationStatus, condition metav1.Condition) error {
	if err := r.store.RecordRevalidation(ctx, incident, rec, condition); err != nil {
		return fmt.Errorf("failed to record the revalidation section of node %s: %w", incident.Name, err)
	}

	return nil
}

// revalidatedCondition returns the condition Revalidated of the Incident. It keeps the time of the last transition of
// the condition while its status stays.
func revalidatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := append([]metav1.Condition(nil), incident.Status.Conditions...)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               v1alpha1.ConditionRevalidated,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionRevalidated)
}
