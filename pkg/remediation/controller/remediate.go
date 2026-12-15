package controller

// This file is the pass of the fault-remediation of NVSentinel in Kubernetes mode (nodestore_loop.go), for the first
// step of the recovery ladder of a node. The remediation section of the status of the Incident is the fault-remediation
// section of the NodeHealth object, with what the remediation state annotation of the Node holds, and the condition
// Remediated replaces the remediation values of the state label of the Node. The RemediationRequest is the maintenance
// CR, which the core fills from the Incident in place of a template.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// waitRequeue is the delay before the next pass of a Pending remediation that waits: for the quarantine of the node,
// for the name of its RemediationRequest, or for its rule set. It is the delay of the poll of a maintenance CR in
// progress in fault-remediation (defaultInProgressRequeueDelay).
const waitRequeue = 30 * time.Second

// lowPriority is the priority of the waits: they wait behind the passes of the nodes that need a decision.
var lowPriority = handler.LowPriority

// remediateNode runs the steps of one pass for the node of an Incident. Step 1, the session check, runs the
// remediation only while the quarantine holds the node, also while its release waits for the revalidation of the node
// (Paused), and only after the drain succeeded (safety rule "Remediation only after a drain"): a drain that a rule
// stopped is never remediated. Step 2 decides the remediation of a node with
// no decision, records it, and ends the pass: the next pass acts on it, so a crash never acts on a decision that is
// not recorded. Step 3 creates the RemediationRequest of a Pending remediation, and step 4 reads the request of a
// remediation in progress. Step 5 revalidates the node of a remediation that succeeded (see revalidate.go). The
// conditions are the states of the stages: Drained is the state of the drain, and Remediated the state of the
// remediation, with no condition for a node with no decision. A pass writes the status at most once, at its end.
func (r *Reconciler) remediateNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return reconcile.Result{}, nil
	}

	// The end of a running drain writes the Incident, and so queues the node.
	conditions := incident.Status.Conditions
	if v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained) != v1alpha1.ReasonSucceeded {
		return reconcile.Result{}, nil
	}

	remediation := incident.Status.Remediation
	reason := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated)

	switch {
	case reason == "",
		// The decision records the section with the condition, in one write.
		(reason == v1alpha1.ReasonPending || reason == v1alpha1.ReasonInProgress) && remediation == nil:
		return reconcile.Result{}, r.decideRemediation(ctx, incident)
	case reason == v1alpha1.ReasonPending:
		return r.advancePending(ctx, incident, remediation)
	case reason == v1alpha1.ReasonInProgress:
		return reconcile.Result{}, r.advanceRunning(ctx, incident, remediation)
	case reason == v1alpha1.ReasonSucceeded:
		return r.revalidate(ctx, incident, remediation)
	case v1alpha1.IncidentResolved(&incident.Spec):
		// The failures of the node resolved after a remediation that failed, or that a rule stopped, for example after
		// a repair outside the pipeline: the node passes its revalidation before the quarantine stage releases it. A
		// remediation that no rule set decided has no section.
		if remediation == nil {
			remediation = &v1alpha1.RemediationStatus{}
		}

		return r.revalidate(ctx, incident, remediation)
	default:
		return reconcile.Result{}, nil // the remediation ended
	}
}

// decideRemediation is step 2, the remediation decision. A node with no candidate has nothing to remediate: the pass
// records nothing, as fault-remediation records nothing for a fault with the action NONE, and a change of the
// Incident queues the node again. The rule sets read the Node from the API server, as the stop rule sets of
// fault-remediation do (readNodeForRuleSets). The pass records the decision in one write.
func (r *Reconciler) decideRemediation(ctx context.Context, incident *v1alpha1.Incident) error {
	logger := klog.FromContext(ctx)

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		logger.V(2).Info("No open failure of the node starts its recovery ladder with an action", "node",
			incident.Name)

		return nil
	}

	node, err := r.readLiveNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	decision, err := r.policies.Decide(ctx, candidates, node)
	if err != nil {
		return fmt.Errorf("failed to decide the remediation of node %s: %w", incident.Name, err)
	}

	remediation, condition := decided(incident, decision)
	if err := r.recordRemediation(ctx, incident, remediation, condition); err != nil {
		return err
	}

	logger.V(2).Info("Recorded the remediation decision", "node", incident.Name, "ruleSet", decision.RuleSet,
		"reason", condition.Reason, "action", decision.Candidate.Step.Action)

	return nil
}

// decided returns the remediation section and the condition Remediated of a decision. A rule set that stops the
// remediation, or no match, gives Stopped, with no section when no rule set matched. A first step at the scope of a
// node group gives Failed, as an action with no remediation configuration does in fault-remediation: the stage
// remediates only nodes and their devices yet. Else the remediation is Pending, with the entity that the action acts
// on and the name of its RemediationRequest.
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

// advancePending is step 3: it moves a Pending remediation on (advancePending and createRequest of fault-remediation).
// A RemediationRequest that exists, from before a crash or a lost write, gives InProgress with no create. Else the
// remediation needs an open failure that still starts its recovery ladder with the action (qualifyingFault): with
// none, it gives Failed with no request. recheckBeforeCreate reads the Node and the Incident again before the create.
// A remediation that waits queues the node again after waitRequeue.
func (r *Reconciler) advancePending(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	existing, err := r.requests.Get(ctx, remediation.Request)
	if err != nil {
		return reconcile.Result{}, err
	}

	if existing != nil {
		if !requests.Owned(existing, incident) {
			logger.Error(requests.ErrRequestOwnerMismatch, "The remediation waits for the name of its "+
				"RemediationRequest", "node", incident.Name, "request", remediation.Request)

			return waitResult(), nil
		}

		return reconcile.Result{}, r.recordRunning(ctx, incident, remediation, existing)
	}

	target := remediationTarget(incident, remediation)

	if !evaluator.NeedsAction(incident, remediation.Action, target) {
		logger.Info("No open failure of the node needs the action of the Pending remediation; "+
			"it fails with no RemediationRequest", "node", incident.Name, "action", remediation.Action)

		return reconcile.Result{}, r.recordRemediation(ctx, incident, remediation, remediatedCondition(incident,
			metav1.ConditionFalse, v1alpha1.ReasonFailed, fmt.Sprintf(
				"No open failure of the node starts its recovery ladder with %s any more", remediation.Action)))
	}

	// A recorded rule set that the RemediationPolicies no longer have waits, as a recorded drain does: the
	// remediation does not choose another rule set.
	parameters, ok := r.policies.Parameters(remediation.RuleSet)
	if !ok {
		logger.Error(nil, "Recorded rule set is not in the RemediationPolicies", "node", incident.Name,
			"ruleSet", remediation.RuleSet)

		return waitResult(), nil
	}

	if create, result, err := r.recheckBeforeCreate(ctx, incident, "RemediationRequest"); !create || err != nil {
		return result, err
	}

	request, err := r.requests.Create(ctx, incident, remediation.Request, target, remediation.Action, parameters)
	if requests.IsRequestCollision(err) {
		logger.Error(err, "The remediation waits for the name of its RemediationRequest", "node", incident.Name)

		return waitResult(), nil
	}

	if err != nil {
		return reconcile.Result{}, err
	}

	return reconcile.Result{}, r.recordRunning(ctx, incident, remediation, request)
}

// recheckBeforeCreate reads the Node and the Incident again before the create of a request of the kind kind: a
// RemediationRequest, or the ValidationRequest of a revalidation (recheckBeforeCreate of fault-remediation). It returns
// false when the pass must not go on to the create.
//
// The Node read applies the rule with which the quarantine is lost at an uncordon or an untaint (see quarantineLost).
// So the node waits with no request, and queues again after waitRequeue. A Node that is gone gets no request.
//
// Last, the pass reads the Incident again from the cache (see incidentChangedSince). An end of the quarantine, or a
// change of the failures, that the cache got during the Node read stops the create. The change queues the node, and
// the next pass checks again.
func (r *Reconciler) recheckBeforeCreate(ctx context.Context, incident *v1alpha1.Incident, kind string) (create bool,
	result reconcile.Result, err error) {
	logger := klog.FromContext(ctx)

	node, err := r.readLiveNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return false, reconcile.Result{}, nil
	}

	if err != nil {
		return false, reconcile.Result{}, fmt.Errorf("failed to check the quarantine of node %s before the create: %w",
			incident.Name, err)
	}

	if lost := quarantineLost(node, incident.Status.Quarantine); lost != "" {
		logger.Info("The node lost the "+lost+" of its quarantine; it waits with no "+kind, "node", incident.Name)

		return false, waitResult(), nil
	}

	changed, err := r.incidentChangedSince(ctx, incident)
	if err != nil {
		return false, reconcile.Result{}, err
	}

	if changed {
		logger.V(2).Info("The quarantine or the failures of the node changed during the pass; it waits with no "+
			kind, "node", incident.Name)

		return false, reconcile.Result{}, nil
	}

	return true, reconcile.Result{}, nil
}

// quarantineLost applies the rule with which fault-quarantine cancels a session at an uncordon or an untaint by someone
// else (DetectManualChange of fault-quarantine). It returns "cordon" when the quarantine of the Incident cordoned the
// node and the Node is not cordoned. It returns "taint" when the Node lacks a taint of the quarantine, with its key and
// its effect. Else it returns "".
func quarantineLost(node *corev1.Node, quarantine *v1alpha1.QuarantineStatus) string {
	if quarantine == nil {
		return ""
	}

	if quarantine.Cordoned && !node.Spec.Unschedulable {
		return "cordon"
	}

	for _, want := range quarantine.Taints {
		if !slices.ContainsFunc(node.Spec.Taints, func(t corev1.Taint) bool {
			return t.Key == want.Key && t.Effect == want.Effect
		}) {
			return "taint"
		}
	}

	return ""
}

// incidentChangedSince reads the Incident again from the cache (viewChangedSince of fault-remediation), so it makes no
// API call. It reports a change when the Incident is gone or is another object, when the quarantine no longer holds
// the node, or when its spec has another generation. The watch brings each write to the cache, so the read sees a
// change that the cache got during the pass, for example a failure that cleared during the Node read.
func (r *Reconciler) incidentChangedSince(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	cur, err := r.store.Get(ctx, incident.Name)
	if err != nil {
		return false, fmt.Errorf("failed to read the Incident %s again: %w", incident.Name, err)
	}

	return cur == nil || cur.UID != incident.UID || cur.Generation != incident.Generation ||
		!v1alpha1.QuarantineHolds(cur.Status.Conditions), nil
}

// recordRunning records the RemediationRequest of a Pending remediation, with the condition Remediated InProgress
// (recordCreated of fault-remediation): the request that the pass created, or one from before a crash.
func (r *Reconciler) recordRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, request *v1alpha1.RemediationRequest) error {
	running := remediation.DeepCopy()
	running.StartTime = new(request.CreationTimestamp)

	return r.recordRemediation(ctx, incident, running, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, fmt.Sprintf("Waiting for the RemediationRequest %s to remediate the node with %s",
			request.Name, remediation.Action)))
}

// advanceRunning is step 4: it reads the RemediationRequest of a remediation in progress (advanceRunning of
// fault-remediation). A request in progress waits: its next change queues the node. A request that succeeded gives
// Succeeded. A request that failed, that its plugin refused, or that is gone gives Failed, for example when an operator
// deletes it. No timer ends a remediation, as no timer ends a record in fault-remediation.
func (r *Reconciler) advanceRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) error {
	state, condition, err := r.requests.GetCRState(ctx, remediation.Request)
	if err != nil {
		return err
	}

	var remediated metav1.Condition

	switch state {
	case requests.CRStateInProgress:
		return nil
	case requests.CRStateSucceeded:
		remediated = remediatedCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			fmt.Sprintf("Remediated with %s by the RemediationRequest %s", remediation.Action, remediation.Request))
	case requests.CRStateFailed, requests.CRStateRefused, requests.CRStateNotFound:
		remediated = remediatedCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonFailed,
			endMessage(remediation, state, condition))
	}

	klog.FromContext(ctx).V(2).Info("The RemediationRequest of a remediation ended", "node", incident.Name,
		"request", remediation.Request, "crState", state, "reason", remediated.Reason)

	return r.recordRemediation(ctx, incident, remediation, remediated)
}

// endMessage describes a RemediationRequest that ended without success, with the message of its plugin.
func endMessage(remediation *v1alpha1.RemediationStatus, state requests.CRState, condition *metav1.Condition) string {
	detail := ""
	if condition != nil {
		detail = ": " + cmp.Or(condition.Message, condition.Reason)
	}

	switch state {
	case requests.CRStateRefused:
		return fmt.Sprintf("The RemediationRequest %s was refused%s", remediation.Request, detail)
	case requests.CRStateNotFound:
		return fmt.Sprintf("The RemediationRequest %s is gone", remediation.Request)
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

// readLiveNode uses the API reader to bypass the informer cache.
func (r *Reconciler) readLiveNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.nodes.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("failed to read node %s from the API: %w", nodeName, err)
	}

	return node, nil
}

// waitResult queues a remediation that waits again after waitRequeue, behind the nodes that need a decision.
func waitResult() reconcile.Result {
	return reconcile.Result{RequeueAfter: waitRequeue, Priority: &lowPriority}
}

// recordRemediation writes the remediation section of the Incident and the condition Remediated, in the one write of
// the pass.
func (r *Reconciler) recordRemediation(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, condition metav1.Condition) error {
	if err := r.store.RecordRemediation(ctx, incident, remediation, condition); err != nil {
		return fmt.Errorf("failed to record the remediation section of node %s: %w", incident.Name, err)
	}

	return nil
}

// remediatedCondition returns the condition Remediated of the Incident. It keeps the time of the last transition of
// the condition while its status stays.
func remediatedCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := append([]metav1.Condition(nil), incident.Status.Conditions...)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               v1alpha1.ConditionRemediated,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionRemediated)
}

// stopMessage describes a decision that stops the remediation.
func stopMessage(decision *evaluator.Decision) string {
	if decision.RuleSet == "" {
		return "No rule set of the RemediationPolicies matches the failures of the node: it is not remediated"
	}

	return "Stopped by the rule set " + decision.RuleSet + ": the node is not remediated"
}
