package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decision is the decision of step 2, which step 4 applies as it is.
type decision struct {
	// remediation is the remediation section of the decision.
	remediation *v1alpha1.RemediationStatus
	// condition is the condition Remediated of the pass.
	condition metav1.Condition
	// failure is the error of a pass that cannot go on: the pass records the condition, and then fails.
	failure error
	// create is true when step 4 creates the RemediationRequest of the section.
	create bool
	// parameters holds the parameters of the RemediationRequest that step 4 creates.
	parameters map[string]string
}

// decide is step 2: it follows a request in progress, keeps an ended remediation, or decides a new one or Skipped.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidates
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	remediation := incident.Status.Remediation
	resolved := v1alpha1.IncidentResolved(&incident.Spec)
	current := stage.CurrentCondition(incident, v1alpha1.ConditionRemediated)

	switch {
	case requestRuns(incident):
		return r.decideRequest(ctx, incident, remediation, resolved)
	case remediation != nil:
		return decision{remediation: remediation, condition: current}, nil
	case resolved:
		return r.decideSkipped(ctx, incident)
	default:
		return r.decideNewRemediation(ctx, incident)
	}
}

// decideSkipped gives Skipped to a resolved Incident with no remediation, when its rule turns the remediation on.
func (r *Reconciler) decideSkipped(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	on, err := r.turnsOn(ctx, incident, pipelinepolicy.AllFailures(incident))
	if err != nil || !on {
		return decision{}, err
	}

	return decision{condition: remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
		"The failures of the node were resolved before the remediation")}, nil
}

// turnsOn reports whether the rule that decides the remediation of failures on the live Node turns the remediation on.
func (r *Reconciler) turnsOn(ctx context.Context, incident *v1alpha1.Incident,
	failures []*v1alpha1.IncidentEntry) (bool, error) {
	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return false, nil
	}

	if err != nil {
		return false, err
	}

	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Remediation, failures, node)
	if err != nil {
		return false, fmt.Errorf("failed to decide the remediation of node %s: %w", incident.Name, err)
	}

	return rule.Section != nil && rule.Section.Enabled, nil
}

// decideNewRemediation decides the remediation of the open failures whose recovery ladder starts with an action.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.decideCandidate
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.readNodeForRuleSets
func (r *Reconciler) decideNewRemediation(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	logger := klog.FromContext(ctx)

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		return r.decideNoAction(ctx, incident)
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return decision{}, nil
	}

	if err != nil {
		return decision{}, err
	}

	result, err := evaluator.Decide(ctx, r.policies, candidates, node)
	if err != nil {
		return decision{}, fmt.Errorf("failed to decide the remediation of node %s: %w", incident.Name, err)
	}

	if result.Stopped {
		logger.V(2).Info("The policy stops the remediation", "node", incident.Name, "ruleSet", result.RuleSet)

		return decision{}, nil
	}

	remediation := decided(incident, result)

	logger.V(2).Info("Decided the remediation", "node", incident.Name, "ruleSet", result.RuleSet,
		"stopped", result.Stopped, "action", result.Candidate.Step.Action, "request", remediation.Request)

	return decision{remediation: remediation, condition: decidedCondition(incident, remediation, candidates)}, nil
}

// decided returns the remediation section of the decision of a rule that turns the remediation on.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.newRecord
func decided(incident *v1alpha1.Incident, result *evaluator.Decision) *v1alpha1.RemediationStatus {
	step := result.Candidate.Step
	remediation := &v1alpha1.RemediationStatus{RuleSet: result.RuleSet, ObservedGeneration: incident.Generation}

	switch {
	case step.Scope != "" && step.Scope != v1alpha1.ScopeNode && step.Scope != v1alpha1.ScopeDevice:
		remediation.Action = step.Action
	default:
		remediation.Action = step.Action
		remediation.Target = new(result.Candidate.Target)
		remediation.Request = stage.RequestName(incident.Name)
		remediation.StartTime = new(metav1.Now())
	}

	return remediation
}

// decidedCondition returns the condition Remediated of a new decision: InProgress with a request, else Failed.
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.evaluateStop
func decidedCondition(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	candidates []evaluator.Candidate) metav1.Condition {
	if remediation.Request != "" {
		return running(incident, remediation)
	}

	return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
		scopeMessage(candidates, remediation.Action))
}

// decideNoAction decides Failed for open failures with no action, when the rule turns the remediation on.
func (r *Reconciler) decideNoAction(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	on, err := r.turnsOn(ctx, incident, pipelinepolicy.OpenFailures(incident))
	if err != nil || !on {
		return decision{}, err
	}

	err = fmt.Errorf("no open failure of node %s starts its recovery ladder with an action", incident.Name)

	return decision{condition: remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
		"No open failure of the node starts its recovery ladder with an action: report a failure that needs no "+
			"remediation as INFO, or turn the remediation off in the policy"), failure: err}, nil
}

// scopeMessage says why the stage does not remediate action: the first step is at the scope of a node group.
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

// execute is step 4: it creates the request of a decision to create and returns InProgress, else the condition of d.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRecords
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.createRequest
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	d decision) (metav1.Condition, time.Duration, error) {
	if !d.create {
		return d.condition, 0, nil
	}

	remediation := d.remediation
	if _, err := r.requests.Create(ctx, incident, remediation.Request, *remediation.Target, remediation.Action,
		d.parameters); err != nil {
		return metav1.Condition{}, 0, err
	}

	return running(incident, remediation), 0, nil
}

// decideRequest follows the RemediationRequest of a remediation in progress until the request ends.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advancePending
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advanceRunning
func (r *Reconciler) decideRequest(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, resolved bool) (decision, error) {
	if remediation.Target == nil {
		return decision{}, fmt.Errorf("the remediation of node %s has the RemediationRequest %s and no target",
			incident.Name, remediation.Request)
	}

	state, condition, err := r.requests.GetCRState(ctx, incident, remediation.Request, *remediation.Target,
		remediation.Action)
	if err != nil {
		return decision{}, err
	}

	var ended metav1.Condition

	switch state {
	case requests.CRStateNotFound:
		return r.decideCreate(ctx, incident, remediation, resolved), nil
	case requests.CRStateInProgress:
		return decision{remediation: remediation, condition: running(incident, remediation)}, nil
	case requests.CRStateSucceeded:
		ended = remediatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("Remediated with %s by the RemediationRequest %s", remediation.Action, remediation.Request))
	case requests.CRStateFailed, requests.CRStateRefused:
		ended = remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			endMessage(remediation, state, condition))
	}

	klog.FromContext(ctx).V(2).Info("The RemediationRequest of a remediation ended", "node", incident.Name,
		"request", remediation.Request, "crState", state, "reason", ended.Reason)

	return decision{remediation: remediation, condition: ended}, nil
}

// decideCreate decides the create of a RemediationRequest that does not exist, with the parameters of its rule.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.advancePending
func (r *Reconciler) decideCreate(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, resolved bool) decision {
	if !resolved && !evaluator.NeedsAction(incident, remediation.Action, *remediation.Target) {
		klog.FromContext(ctx).Info("No open failure of the node needs the action of the remediation; it fails with "+
			"no RemediationRequest", "node", incident.Name, "action", remediation.Action)

		return decision{remediation: remediation, condition: remediatedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonFailed, fmt.Sprintf("No open failure of the node starts its recovery ladder with %s any "+
				"more", remediation.Action))}
	}

	parameters, ok := r.parameters[remediation.RuleSet]
	if !ok {
		err := fmt.Errorf("the PipelinePolicies have no remediation section in the rule %s of the decision",
			remediation.RuleSet)

		return decision{remediation: remediation, condition: remediatedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonInProgress, fmt.Sprintf("The RemediationRequest %s waits: %v", remediation.Request, err)),
			failure: err}
	}

	return decision{remediation: remediation, create: true, parameters: maps.Clone(parameters)}
}

// running returns the condition Remediated InProgress of a remediation with a RemediationRequest.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.recordCreated
func running(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus) metav1.Condition {
	return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonInProgress, fmt.Sprintf(
		"Waiting for the RemediationRequest %s to remediate the node with %s", remediation.Request, remediation.Action))
}

// requestRuns reports whether the remediation has a RemediationRequest that did not end: the condition is InProgress.
func requestRuns(incident *v1alpha1.Incident) bool {
	remediation := incident.Status.Remediation

	return remediation != nil && remediation.Request != "" &&
		v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) == v1alpha1.ReasonInProgress
}

// drainDone reports whether the condition Drained has the reason Succeeded or Skipped.
func drainDone(incident *v1alpha1.Incident) bool {
	switch v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionDrained) {
	case v1alpha1.ReasonSucceeded, v1alpha1.ReasonSkipped:
		return true
	default:
		return false
	}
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

// remediatedCondition returns the condition Remediated of the Incident.
func remediatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionRemediated, status, reason, message)
}
