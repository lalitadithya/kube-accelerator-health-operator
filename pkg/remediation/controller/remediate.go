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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// decision is the decision of step 2: the remediation section, the condition Remediated of the pass, and the
// RemediationRequest that step 4 creates. Step 4 applies the decision as it is, and checks nothing again.
type decision struct {
	remediation *v1alpha1.RemediationStatus
	condition   metav1.Condition
	// failure is the error of a pass that cannot go on, such as a lost rule. The pass records the condition, which
	// shows the cause, and returns failure. The rate limiter then runs the pass again.
	failure error
	// create is true when step 4 creates the RemediationRequest of the section, with parameters. The condition of
	// the pass is then the condition after the create. A decision that creates nothing has the condition of the pass.
	create     bool
	parameters map[string]string
}

// decide is step 2. Step 1 lets it decide only after the drain of the generation. It follows the RemediationRequest of
// a remediation in progress (see decideRequest). A remediation that ended keeps its condition, which gets the new
// generation. While a failure is open, a node with no remediation section gets a decision (see decideNewRemediation).
// A resolved Incident with no remediation section gets Skipped (see decideSkipped).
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

// decideSkipped decides for a resolved Incident whose remediation never started. The rules read all the failures, the
// resolved ones too. When the rule that decides turns the remediation on, the condition is Skipped: the revalidation
// stage counts it as done. Else the policy stops the remediation, and the stage writes nothing.
func (r *Reconciler) decideSkipped(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	on, err := r.turnsOn(ctx, incident, pipelinepolicy.AllFailures(incident))
	if err != nil || !on {
		return decision{}, err
	}

	return decision{condition: remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
		"The failures of the node were resolved before the remediation")}, nil
}

// turnsOn reports whether the rule that decides the remediation of failures on the live Node turns the remediation on.
// A Node that does not exist turns nothing on.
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

// decideNewRemediation decides the remediation. The candidates are the open failures whose recovery ladder starts with
// an action. The drain of the generation covers each candidate: the scope of a drain covers each action of the
// remediation (see stage.DrainScope), so the stage checks no scope. The rules read the failures of the candidates and
// the live Node. When no rule with a remediation section matches, or the rule turns the remediation off, the policy
// stops the remediation: the stage writes nothing. It decides nothing while the Node does not exist.
//
// With no candidate, and a policy that turns the remediation on for the open failures, the condition is Failed, and
// the pass fails. The incident service refuses a CRITICAL or WARNING report with no action, so only a direct write
// of the spec gives such a failure.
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
		return decision{}, nil // the Node is gone: the TTL controller deletes the Incident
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

// decided returns the remediation section of a decision of a rule that turns the remediation on, with the generation
// of the Incident. A first step at the scope of a node group has the action and no target: its condition is Failed,
// as for an action with no remediation configuration in fault-remediation. The stage remediates only nodes and devices
// yet. Else the decision has its target, and the name of its RemediationRequest, and its start is the time of the
// decision.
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

// decidedCondition returns the condition Remediated of a new decision: InProgress for a decision with a
// RemediationRequest, in the same write as the decision. Step 4 then creates the request. A decision with no request
// gets its end: Failed for a first step at the scope of a node group.
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.evaluateStop
func decidedCondition(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	candidates []evaluator.Candidate) metav1.Condition {
	if remediation.Request != "" {
		return running(incident, remediation)
	}

	return remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
		scopeMessage(candidates, remediation.Action))
}

// decideNoAction decides for open failures with no recovery step that has an action. A policy that turns the
// remediation on for them gives Failed, and the pass fails and runs again: a CRITICAL or WARNING failure needs an
// action. Else the policy stops the remediation, and the stage writes nothing.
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

// execute is step 4. It applies the decision as it is. A decision to create creates the RemediationRequest of the
// remediation in progress, and returns InProgress. A request that another object controls holds the name: the pass
// fails, and the next pass tries again. A decision that creates nothing returns its condition.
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

// decideRequest follows the RemediationRequest of a remediation in progress, and returns the decision with its
// condition: InProgress while the request runs, then the end of the request. A request that failed, or that its
// plugin refused, gives Failed. No timer ends a remediation, as in fault-remediation. A request that the Incident does
// not control, or a request of another target or action, is not its request. A remediation with a request and no
// target is an error.
//
// Step 1 lets the stage act only after the drain of the generation: it records the end of a request only then. For a
// request that does not exist, see decideCreate.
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

// decideCreate decides a remediation in progress whose RemediationRequest does not exist. The Incident is the source
// of truth. Thus step 4 creates the request, also again after its deletion, with the parameters of the recorded rule.
// fault-remediation fails the remediation instead. While a failure is open, with no open failure that still needs the
// action, the remediation fails with no request. After the resolution, the decision of the stage stands: the request
// runs to its end. When the PipelinePolicies lost the remediation section of the recorded rule, the condition shows
// the cause, and the pass fails.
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

	// The remediation does not choose another rule when the PipelinePolicies lost the remediation section of the
	// recorded rule. The controller reads the policies only when it starts, and a start queues each Incident.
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

// requestRuns reports whether the remediation has a RemediationRequest that did not end: the condition Remediated is
// InProgress.
func requestRuns(incident *v1alpha1.Incident) bool {
	remediation := incident.Status.Remediation

	return remediation != nil && remediation.Request != "" &&
		v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated) == v1alpha1.ReasonInProgress
}

// drainDone reports whether the drain stage is done for the generation: the condition Drained is Succeeded, or Skipped
// when the failures were resolved before the drain started. Step 1 checks that the condition has the generation of the
// Incident.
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
