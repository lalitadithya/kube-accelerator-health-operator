package controller

// This file is the business logic of steps 2 and 4 of a pass, for the first step of the recovery ladder. The
// remediation section and the condition Remediated of the Incident replace the NodeHealth section, the state annotation
// and the state label of the Node. The RemediationRequest replaces the maintenance CR, with no template.

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decide is step 2. It returns the recorded remediation, unless the remediation needs a new decision from the
// PipelinePolicies (see decideNewRemediation). A new decision comes with no remediation section. It also comes after
// a stop with no rule set, when the Incident has a newer generation. The decision is the remediation section only: step
// 4 gives the condition Remediated.
//
// A stop with no rule set means that no rule matched, or that no open failure inside the drain had an action. So a
// later failure can get a remediation, as fault-remediation evaluates each fault on its own. A rule that turns the
// remediation off stops it for good.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidates
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (*v1alpha1.RemediationStatus, error) {
	remediation := incident.Status.Remediation

	switch {
	case remediation == nil,
		v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) == v1alpha1.ReasonStopped &&
			remediation.RuleSet == "" && remediation.ObservedGeneration < incident.Generation:
		return r.decideNewRemediation(ctx, incident, remediation)
	default:
		return remediation, nil
	}
}

// decideNewRemediation decides the remediation. The candidates are the open failures whose recovery ladder starts with
// an action inside the drain. With no candidate, the decision has no rule set, and step 4 gives Stopped. The rules read
// the failures of the candidates and the live Node. It decides nothing while the Node does not exist: it then returns
// recorded.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidate
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.readNodeForRuleSets
func (r *Reconciler) decideNewRemediation(ctx context.Context, incident *v1alpha1.Incident,
	recorded *v1alpha1.RemediationStatus) (*v1alpha1.RemediationStatus, error) {
	logger := klog.FromContext(ctx)
	stop := &v1alpha1.RemediationStatus{ObservedGeneration: incident.Generation}

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		logger.V(2).Info("No open failure of the node starts its recovery ladder with an action", "node",
			incident.Name)

		return stop, nil
	}

	covered := evaluator.InsideDrain(candidates, incident.Status.Drain)
	if len(covered) == 0 {
		logger.Info("The drain does not cover the recovery of an open failure of the node", "node", incident.Name,
			"devices", incident.Status.Drain.Devices)

		return stop, nil
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return recorded, nil
	}

	if err != nil {
		return recorded, err
	}

	decision, err := evaluator.Decide(ctx, r.policies, covered, node)
	if err != nil {
		return recorded, fmt.Errorf("failed to decide the remediation of node %s: %w", incident.Name, err)
	}

	remediation := decided(incident, decision)

	logger.V(2).Info("Decided the remediation", "node", incident.Name, "ruleSet", decision.RuleSet,
		"stopped", decision.Stopped, "action", decision.Candidate.Step.Action, "request", remediation.Request)

	return remediation, nil
}

// decided returns the remediation section of a decision, with the generation of the Incident. A stop, or no match,
// has only the rule set, which is empty when no rule matched. A first step at the scope of a node group has the
// action and no target: step 4 gives Failed, as for an action with no remediation configuration in fault-remediation.
// The stage remediates only nodes and devices yet. Else the decision has its target, and the name of its
// RemediationRequest, and its start is the time of the decision.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.newRecord
func decided(incident *v1alpha1.Incident, decision *evaluator.Decision) *v1alpha1.RemediationStatus {
	step := decision.Candidate.Step
	remediation := &v1alpha1.RemediationStatus{RuleSet: decision.RuleSet, ObservedGeneration: incident.Generation}

	switch {
	case decision.Stopped:
	case step.Scope != "" && step.Scope != v1alpha1.ScopeNode && step.Scope != v1alpha1.ScopeDevice:
		remediation.Action = step.Action
	default:
		remediation.Action = step.Action
		remediation.Target = new(decision.Candidate.Target)
		remediation.Request = stage.RequestName(incident.Name)
		remediation.StartTime = new(metav1.Now())
	}

	return remediation
}

// decidedNotStarted reports whether step 3 recorded a decision that step 4 did not execute yet: a remediation section
// with no condition Remediated, or with Pending, the reason of such a decision in an earlier format. A decision with a
// RemediationRequest is also new after a stop with no rule set: its generation is not older than the stop. After the
// resolution of the failures, a stop of a request is newer than the decision of the request. The resolution gives the
// Incident a new generation.
func decidedNotStarted(incident *v1alpha1.Incident) bool {
	remediation := incident.Status.Remediation
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)

	switch {
	case remediation == nil:
		return false
	case condition == nil || condition.Reason == v1alpha1.ReasonPending:
		return true
	default:
		return remediation.Request != "" && condition.Reason == v1alpha1.ReasonStopped &&
			remediation.ObservedGeneration >= condition.ObservedGeneration
	}
}

// execute is step 4. It returns the condition Remediated of a decision with no RemediationRequest: Stopped, or Failed
// for a first step at the scope of a node group. It creates the RemediationRequest of a decision that step 4 did not
// execute yet, and follows the request of a remediation in progress. After the resolution of the failures, it creates
// no request: a decision with no request yet gives Stopped. A remediation in another state needs no action.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.RemediationStatus) (metav1.Condition, time.Duration, error) {
	switch {
	case decision == nil:
		return metav1.Condition{}, 0, nil
	case decision.Request == "":
		return outcome(incident, decision), 0, nil
	case decidedNotStarted(incident) && v1alpha1.IncidentResolved(&incident.Spec):
		return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The failures of the node were resolved before its RemediationRequest: the node is not remediated"), 0, nil
	case v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) ==
		v1alpha1.ReasonInProgress:
		return r.advanceRunning(ctx, incident, decision, v1alpha1.IncidentResolved(&incident.Spec))
	case decidedNotStarted(incident):
		return r.advancePending(ctx, incident, decision)
	default:
		return metav1.Condition{}, 0, nil
	}
}

// outcome returns the condition Remediated of a decision with no RemediationRequest. The decision has the rule set and
// the action, and the Incident gives the cause of a decision with no rule set.
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.evaluateStop
func outcome(incident *v1alpha1.Incident, decision *v1alpha1.RemediationStatus) metav1.Condition {
	candidates := evaluator.Candidates(incident)
	drain := incident.Status.Drain

	var message string

	switch {
	case decision.RuleSet != "" && decision.Action != "":
		return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			scopeMessage(candidates, decision.Action))
	case decision.RuleSet != "":
		message = "The rule " + decision.RuleSet + " turns the remediation off: the node is not remediated"
	case len(candidates) == 0:
		message = "No open failure of the node starts its recovery ladder with an action: it is not remediated"
	case len(evaluator.InsideDrain(candidates, drain)) == 0:
		message = "The drain moved only the pods of " + stage.DeviceNames(drain.Devices) + ", and the first recovery " +
			"step of each open failure acts outside these devices: the node is not remediated"
	default:
		message = "No rule of the PipelinePolicies with a remediation section matches the failures of the node: it " +
			"is not remediated"
	}

	return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, message)
}

// scopeMessage says why the stage does not remediate action: the first step of the failure is at the scope of a node
// group. The candidate of action gives the failure and the scope.
func scopeMessage(candidates []evaluator.Candidate, action string) string {
	for _, candidate := range candidates {
		if scope := candidate.Step.Scope; candidate.Step.Action == action && scope != v1alpha1.ScopeNode &&
			scope != v1alpha1.ScopeDevice {
			return fmt.Sprintf("The recovery ladder of %s starts with the scope %s: only the scopes %s and %s are "+
				"remediated yet", candidate.Entry.Type, scope, v1alpha1.ScopeNode, v1alpha1.ScopeDevice)
		}
	}

	return fmt.Sprintf("The recovery ladder starts with %s at another scope than %s and %s: only these scopes are "+
		"remediated yet", action, v1alpha1.ScopeNode, v1alpha1.ScopeDevice)
}

// advancePending creates the RemediationRequest of a decision that step 4 did not execute yet, and returns
// InProgress. A request from before a crash or a failed write counts as created. A request that another object controls
// holds the name: the pass fails, and the next pass tries again.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advancePending
func (r *Reconciler) advancePending(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (metav1.Condition, time.Duration, error) {
	existing, err := r.requests.Get(ctx, remediation.Request)
	if err != nil {
		return metav1.Condition{}, 0, err
	}

	if existing == nil {
		return r.createRequest(ctx, incident, remediation)
	}

	if !metav1.IsControlledBy(existing, incident) {
		return metav1.Condition{}, 0, fmt.Errorf("the remediation waits for the name of its RemediationRequest "+
			"%s: %w", remediation.Request, kubeclient.ErrOwnerMismatch)
	}

	return running(incident, remediation), 0, nil
}

// createRequest creates the RemediationRequest of a remediation, and returns InProgress. A decided remediation creates
// its first request, and a remediation in progress creates its request again when the request is gone. With no open
// failure that still needs the action, the remediation fails with no request.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
func (r *Reconciler) createRequest(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (metav1.Condition, time.Duration, error) {
	logger := klog.FromContext(ctx)
	target := remediationTarget(incident, remediation)

	// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advancePending
	if !evaluator.NeedsAction(incident, remediation.Action, target) {
		logger.Info("No open failure of the node needs the action of the remediation; it fails with no "+
			"RemediationRequest", "node", incident.Name, "action", remediation.Action)

		return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed, fmt.Sprintf(
			"No open failure of the node starts its recovery ladder with %s any more", remediation.Action)), 0, nil
	}

	// The remediation waits for a recorded rule that the PipelinePolicies no longer have with a remediation section: it
	// does not choose another rule. The controller reads the policies only when it starts, and a start queues each
	// Incident.
	parameters, ok := r.parameters[remediation.RuleSet]
	if !ok {
		logger.Error(nil, "Recorded rule is not a rule with a remediation section of the PipelinePolicies", "node",
			incident.Name, "ruleSet", remediation.RuleSet)

		return metav1.Condition{}, 0, nil
	}

	if _, err := r.requests.Create(ctx, incident, remediation.Request, target, remediation.Action,
		maps.Clone(parameters)); err != nil {
		return metav1.Condition{}, 0, err
	}

	return running(incident, remediation), 0, nil
}

// running returns the condition Remediated InProgress of the RemediationRequest that the pass created or adopted.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordCreated
func running(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus) metav1.Condition {
	return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress, fmt.Sprintf(
		"Waiting for the RemediationRequest %s to remediate the node with %s", remediation.Request, remediation.Action))
}

// advanceRunning reads the RemediationRequest of a remediation in progress, and returns its end. The stage waits for
// the next change of a request in progress. A request that failed, or that its plugin refused, gives Failed. No timer
// ends a remediation, as in fault-remediation.
//
// The Incident is the source of truth. Thus while a failure is open, the stage creates a request that is gone again,
// and fault-remediation fails the remediation instead. After the resolution of the failures, a request that is gone
// gives Stopped: the stage does not create it again.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) advanceRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, resolved bool) (metav1.Condition, time.Duration, error) {
	state, condition, err := r.requests.GetCRState(ctx, remediation.Request)
	if err != nil {
		return metav1.Condition{}, 0, err
	}

	var remediated metav1.Condition

	switch state {
	case requests.CRStateInProgress:
		return metav1.Condition{}, 0, nil
	case requests.CRStateNotFound:
		if resolved {
			return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, fmt.Sprintf(
				"The RemediationRequest %s is gone, and the failures of the node are resolved: it is not created "+
					"again", remediation.Request)), 0, nil
		}

		klog.FromContext(ctx).Info("The RemediationRequest of the remediation in progress is gone: the stage "+
			"creates it again", "node", incident.Name, "request", remediation.Request)

		return r.createRequest(ctx, incident, remediation)
	case requests.CRStateSucceeded:
		remediated = remediatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("Remediated with %s by the RemediationRequest %s", remediation.Action, remediation.Request))
	case requests.CRStateFailed, requests.CRStateRefused:
		remediated = remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			endMessage(remediation, state, condition))
	}

	klog.FromContext(ctx).V(2).Info("The RemediationRequest of a remediation ended", "node", incident.Name,
		"request", remediation.Request, "crState", state, "reason", remediated.Reason)

	return remediated, 0, nil
}

// endMessage describes a RemediationRequest that ended with no success, with the message of its plugin.
func endMessage(remediation *v1alpha1.RemediationStatus, state requests.CRState, condition *metav1.Condition) string {
	detail := ""
	if condition != nil {
		detail = ": " + cmp.Or(condition.Message, condition.Reason)
	}

	switch state {
	case requests.CRStateRefused:
		return fmt.Sprintf("The RemediationRequest %s was refused%s", remediation.Request, detail)
	case requests.CRStateFailed, requests.CRStateInProgress, requests.CRStateSucceeded, requests.CRStateNotFound:
		fallthrough
	default:
		return fmt.Sprintf("The RemediationRequest %s failed%s", remediation.Request, detail)
	}
}

// remediationTarget returns the entity that the action of the remediation acts on: the recorded target, or the node
// for a remediation that recorded no target.
func remediationTarget(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus) v1alpha1.EntitySelector {
	if remediation.Target != nil {
		return *remediation.Target
	}

	return v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: incident.Name}
}

// remediatedCondition returns the condition Remediated of the Incident.
func remediatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, status, reason, message)
}
