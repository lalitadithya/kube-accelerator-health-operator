package controller

// This file is the business logic of steps 2 and 4 of a pass. It ports the pass of fault-remediation in Kubernetes mode
// (nodestore_loop.go), for the first step of the recovery ladder. The remediation section and the condition Remediated
// of the Incident replace the NodeHealth section, the state annotation and the state label of the Node. The
// RemediationRequest replaces the maintenance CR, with no template.

import (
	"cmp"
	"context"
	"fmt"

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

// decideRemediation is step 2. The condition Remediated is the state of the remediation: a node with no decision has
// no condition. It returns the recorded remediation, unless the remediation needs a new decision (see decide).
func (r *Reconciler) decideRemediation(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	remediation := incident.Status.Remediation
	recorded := record{Section: remediation}

	if condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated); condition != nil {
		recorded.Condition = *condition
	}

	switch reason := recorded.Condition.Reason; {
	case reason == "", reason == v1alpha1.ReasonCancelled, decideAgain(incident),
		// The decision records the section with the condition, so a condition with no section needs a decision.
		(reason == v1alpha1.ReasonPending || reason == v1alpha1.ReasonInProgress) && remediation == nil:
		// After a cancel, the request of the earlier decision has the same name, and counts as the request of the new
		// decision.
		decision, decided, err := r.decide(ctx, incident)
		if err != nil || !decided {
			return recorded, false, err
		}

		return decision, true, nil
	default:
		return recorded, false, nil
	}
}

// decideAgain reports whether a remediation that stopped with no rule set needs a new decision, because the failures of
// the node changed. Such a stop means that no rule set matched, or that no open failure inside the drain had an action.
// So a later failure can get a remediation, as fault-remediation evaluates each fault on its own. A rule set that stops
// the remediation stops it for good.
func decideAgain(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)
	remediation := incident.Status.Remediation

	return condition != nil && condition.Reason == v1alpha1.ReasonStopped &&
		(remediation == nil || remediation.RuleSet == "") && condition.ObservedGeneration != incident.Generation
}

// decide decides the remediation. The candidates are the open failures whose recovery ladder starts with an action
// inside the drain. With no candidate, the decision is Stopped. The rule sets read the live Node, as in
// readNodeForRuleSets of fault-remediation. It decides nothing while the Node does not exist: decided is false.
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (record, bool, error) {
	logger := klog.FromContext(ctx)

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		logger.V(2).Info("No open failure of the node starts its recovery ladder with an action", "node",
			incident.Name)

		return record{Condition: remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"No open failure of the node starts its recovery ladder with an action: it is not remediated")}, true, nil
	}

	covered := evaluator.InsideDrain(candidates, incident.Status.Drain)
	if len(covered) == 0 {
		logger.Info("The drain does not cover the recovery of an open failure of the node", "node", incident.Name,
			"devices", incident.Status.Drain.Devices)

		return record{Condition: remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The drain moved only the pods of "+stage.DeviceNames(incident.Status.Drain.Devices)+", and the first recovery "+
				"step of each open failure acts outside these devices: the node is not remediated")}, true, nil
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return record{}, false, nil
	}

	if err != nil {
		return record{}, false, err
	}

	decision, err := r.policies.Decide(ctx, covered, node)
	if err != nil {
		return record{}, false, fmt.Errorf("failed to decide the remediation of node %s: %w", incident.Name, err)
	}

	remediation, condition := decided(incident, decision)

	logger.V(2).Info("Decided the remediation", "node", incident.Name, "ruleSet", decision.RuleSet,
		"reason", condition.Reason, "action", decision.Candidate.Step.Action)

	return record{Section: remediation, Condition: condition}, true, nil
}

// decided returns the remediation section and the condition Remediated of a decision. A stop, or no match, gives
// Stopped, with no section when no rule set matched. A first step at the scope of a node group gives Failed, as an
// action with no remediation configuration in fault-remediation: the stage remediates only nodes and devices yet. Else
// the remediation is Pending, with its target and the name of its RemediationRequest.
func decided(incident *v1alpha1.Incident, decision *evaluator.Decision) (*v1alpha1.RemediationStatus,
	metav1.Condition) {
	step := decision.Candidate.Step
	remediation := &v1alpha1.RemediationStatus{RuleSet: decision.RuleSet}

	switch {
	case decision.Stopped:
		if decision.RuleSet == "" {
			remediation = nil
		}

		return remediation, remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			stopMessage(decision))
	case step.Scope != "" && step.Scope != v1alpha1.ScopeNode && step.Scope != v1alpha1.ScopeDevice:
		remediation.Action = step.Action

		return remediation, remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			fmt.Sprintf("The recovery ladder of %s starts with the scope %s: only the scopes %s and %s are "+
				"remediated yet", decision.Candidate.Entry.Type, step.Scope, v1alpha1.ScopeNode, v1alpha1.ScopeDevice))
	default:
		remediation.Action = step.Action
		remediation.Target = new(decision.Candidate.Target)
		remediation.Request = requests.Name(incident.Name)

		return remediation, remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonPending,
			fmt.Sprintf("Remediating %s with %s of %s %s, by the rule set %s", decision.Candidate.Entry.Type,
				step.Action, remediation.Target.Kind, remediation.Target.Match, decision.RuleSet))
	}
}

// advance is step 4. It creates the RemediationRequest of a Pending remediation, and follows the request of a
// remediation in progress. A remediation in another state needs no action.
func (r *Reconciler) advance(ctx context.Context, incident *v1alpha1.Incident,
	decision record) (stage.Execution[record], error) {
	switch decision.Condition.Reason {
	case v1alpha1.ReasonPending:
		return r.advancePending(ctx, incident, decision.Section)
	case v1alpha1.ReasonInProgress:
		return r.advanceRunning(ctx, incident, decision.Section, v1alpha1.IncidentResolved(&incident.Spec))
	default:
		return stage.Execution[record]{}, nil
	}
}

// advancePending creates the RemediationRequest of a Pending remediation, and returns InProgress. It ports
// advancePending of fault-remediation. A request from before a crash or a failed write counts as created. A request
// that another object controls holds the name: the pass fails, and the next pass tries again.
func (r *Reconciler) advancePending(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (stage.Execution[record], error) {
	existing, err := r.requests.Get(ctx, remediation.Request)
	if err != nil {
		return stage.Execution[record]{}, err
	}

	if existing == nil {
		return r.createRequest(ctx, incident, remediation)
	}

	if !metav1.IsControlledBy(existing, incident) {
		return stage.Execution[record]{}, fmt.Errorf("the remediation waits for the name of its RemediationRequest "+
			"%s: %w", remediation.Request, kubeclient.ErrOwnerMismatch)
	}

	return stage.Changed(running(incident, remediation, existing)), nil
}

// createRequest creates the RemediationRequest of a remediation, and returns InProgress with the creation time of the
// request. It ports createRequest of fault-remediation. A Pending remediation creates its first request, and a
// remediation in progress creates its request again when the request is gone. With no open failure that still needs
// the action (qualifyingFault), the remediation fails with no request.
func (r *Reconciler) createRequest(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (stage.Execution[record], error) {
	logger := klog.FromContext(ctx)
	target := remediationTarget(incident, remediation)

	if !evaluator.NeedsAction(incident, remediation.Action, target) {
		logger.Info("No open failure of the node needs the action of the remediation; it fails with no "+
			"RemediationRequest", "node", incident.Name, "action", remediation.Action)

		return stage.Changed(record{Section: remediation, Condition: remediatedCondition(incident,
			metav1.ConditionFalse, v1alpha1.ReasonFailed, fmt.Sprintf(
				"No open failure of the node starts its recovery ladder with %s any more", remediation.Action))}), nil
	}

	// The remediation waits for a recorded rule set that the RemediationPolicies no longer have: it does not choose
	// another rule set. The controller reads the policies only when it starts, and a start queues each Incident.
	parameters, ok := r.policies.Parameters(remediation.RuleSet)
	if !ok {
		logger.Error(nil, "Recorded rule set is not in the RemediationPolicies", "node", incident.Name,
			"ruleSet", remediation.RuleSet)

		return stage.Execution[record]{}, nil
	}

	request, err := r.requests.Create(ctx, incident, remediation.Request, target, remediation.Action, parameters)
	if err != nil {
		return stage.Execution[record]{}, err
	}

	return stage.Changed(running(incident, remediation, request)), nil
}

// running returns the record of request, which the pass created or adopted: the condition Remediated InProgress. It
// ports recordCreated of fault-remediation.
func running(incident *v1alpha1.Incident, remediation *v1alpha1.RemediationStatus,
	request *v1alpha1.RemediationRequest) record {
	section := remediation.DeepCopy()
	section.StartTime = new(request.CreationTimestamp)

	return record{Section: section, Condition: remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, fmt.Sprintf("Waiting for the RemediationRequest %s to remediate the node with %s",
			request.Name, remediation.Action))}
}

// advanceRunning reads the RemediationRequest of a remediation in progress, and returns its end. It ports
// advanceRunning of fault-remediation. The stage waits for the next change of a request in progress. A request that
// failed, or that its plugin refused, gives Failed. No timer ends a remediation, as in fault-remediation.
//
// The Incident is the source of truth. Thus while a failure is open, the stage creates a request that is gone again,
// and fault-remediation fails the remediation instead. After the resolution, step 1 cancels a remediation whose request
// is in progress or gone, so this step does not act on one.
func (r *Reconciler) advanceRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, resolved bool) (stage.Execution[record], error) {
	state, condition, err := r.requests.GetCRState(ctx, remediation.Request)
	if err != nil {
		return stage.Execution[record]{}, err
	}

	var remediated metav1.Condition

	switch state {
	case requests.CRStateInProgress:
		return stage.Execution[record]{}, nil
	case requests.CRStateNotFound:
		if resolved {
			return stage.Execution[record]{}, nil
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

	return stage.Changed(record{Section: remediation, Condition: remediated}), nil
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

// stopMessage describes a decision that stops the remediation.
func stopMessage(decision *evaluator.Decision) string {
	if decision.RuleSet == "" {
		return "No rule set of the RemediationPolicies matches the failures of the node: it is not remediated"
	}

	return "Stopped by the rule set " + decision.RuleSet + ": the node is not remediated"
}
