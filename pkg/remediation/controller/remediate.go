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
	"strings"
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

// failuresResolved says why a remediation in progress stops when the failures of its node are resolved.
const failuresResolved = "the failures of the node are resolved"

// waitRequeue is the delay before the next pass of a remediation that waits: for the name of its request, or for its
// rule set. It is the delay of the poll of a maintenance CR in progress in fault-remediation
// (defaultInProgressRequeueDelay).
const waitRequeue = 30 * time.Second

// lowPriority is the priority of the waits: they wait behind the passes of the nodes that need a decision.
var lowPriority = handler.LowPriority

// remediateNode runs the steps of one pass for the node of an Incident. Step 1, the session check, runs the stage
// only while the quarantine holds the node, also while its release waits for the validation of the node (Paused). A
// remediation or a revalidation in progress when the quarantine ends records Cancelled, and when the Node of the
// quarantine was deleted, the stage deletes its requests (see cancel.go). The remediation runs only after the drain
// succeeded (safety rule "Remediation only after a drain"): a drain that a rule stopped is never remediated. Step 2
// decides the remediation of a node with no decision, records it, and ends the pass: the next pass acts on it, so a
// crash never acts on a decision that is not recorded. A remediation that was cancelled is decided again when a failure
// is open again, and a remediation that stopped with no rule set when the failures of the node change. Step 3 creates
// the RemediationRequest of a Pending remediation, and step 4 reads the request of a remediation in progress. When the
// failures of the node are resolved, a remediation in progress stops (endSession of fault-remediation), and step 5
// validates the node (see revalidate.go). The conditions are the states of the stages: Drained is the state of the
// drain, and Remediated the state of the remediation, with no condition for a node with no decision. A pass writes the
// status at most once, at its end.
func (r *Reconciler) remediateNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	conditions := incident.Status.Conditions
	if !v1alpha1.QuarantineHolds(conditions) {
		// A remediation or a revalidation in progress stops, and records Cancelled.
		return reconcile.Result{}, r.endWithQuarantine(ctx, incident)
	}

	remediation := incident.Status.Remediation
	reason := v1alpha1.ConditionReason(conditions, v1alpha1.ConditionRemediated)

	if v1alpha1.IncidentResolved(&incident.Spec) {
		switch {
		case reason == v1alpha1.ReasonPending, reason == v1alpha1.ReasonInProgress && remediation == nil:
			// The failures of the node are resolved before the RemediationRequest (endSession of fault-remediation).
			_, err := r.cancelRemediation(ctx, incident, failuresResolved, false)

			return reconcile.Result{}, err
		case reason == v1alpha1.ReasonInProgress:
			// A request in progress is cancelled, and a request that ended keeps its outcome.
			return reconcile.Result{}, r.advanceRunning(ctx, incident, remediation, true)
		default:
			return r.revalidate(ctx, incident)
		}
	}

	// The end of a running drain writes the Incident, and so queues the node.
	if v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained) != v1alpha1.ReasonSucceeded {
		return reconcile.Result{}, nil
	}

	switch {
	case reason == "", reason == v1alpha1.ReasonCancelled, decideAgain(incident),
		// The decision records the section with the condition, in one write.
		(reason == v1alpha1.ReasonPending || reason == v1alpha1.ReasonInProgress) && remediation == nil:
		// A remediation that was cancelled is decided again for the failures that are open again. A RemediationRequest
		// from before the cancel, with the same name, counts as the request of the new decision, as a maintenance CR of
		// an earlier session does in fault-remediation.
		return reconcile.Result{}, r.decideRemediation(ctx, incident)
	case reason == v1alpha1.ReasonPending:
		return r.advancePending(ctx, incident, remediation)
	case reason == v1alpha1.ReasonInProgress:
		return reconcile.Result{}, r.advanceRunning(ctx, incident, remediation, false)
	default:
		return reconcile.Result{}, nil // the remediation ended
	}
}

// decideAgain reports whether a remediation that stopped with no rule set is decided again: no rule set matched, or
// no open failure inside the drain started its recovery ladder with an action, and the failures of the node changed
// since. fault-remediation evaluates each fault on its own, so a later fault is remediated after an earlier one that
// nothing remediated. A rule set that stops the remediation stops it for good.
func decideAgain(incident *v1alpha1.Incident) bool {
	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRemediated)
	remediation := incident.Status.Remediation

	return condition != nil && condition.Reason == v1alpha1.ReasonStopped &&
		(remediation == nil || remediation.RuleSet == "") && condition.ObservedGeneration != incident.Generation
}

// decideRemediation is step 2, the remediation decision. The candidates are the open failures that start their
// recovery ladder with an action, and whose target is inside the drain: a partial drain lets the stage remediate only
// its devices, as fault-remediation creates no maintenance CR for an action that the drain does not cover. A node with
// no candidate is not remediated: the pass records Stopped. The rule sets read the Node from the API server, as the
// stop rule sets of fault-remediation do (readNodeForRuleSets). The pass records the decision in one write.
func (r *Reconciler) decideRemediation(ctx context.Context, incident *v1alpha1.Incident) error {
	logger := klog.FromContext(ctx)

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		logger.V(2).Info("No open failure of the node starts its recovery ladder with an action", "node",
			incident.Name)

		return r.recordRemediation(ctx, incident, nil, remediatedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "No open failure of the node starts its recovery ladder with an action: it is "+
				"not remediated"))
	}

	covered := evaluator.InsideDrain(candidates, incident.Status.Drain)
	if len(covered) == 0 {
		logger.Info("The drain does not cover the recovery of an open failure of the node", "node", incident.Name,
			"devices", incident.Status.Drain.Devices)

		return r.recordRemediation(ctx, incident, nil, remediatedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "The drain moved only the pods of "+drainedDevices(incident.Status.Drain)+
				", and the first recovery step of each open failure acts outside these devices: the node is not "+
				"remediated"))
	}

	node, err := r.readLiveNode(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}

	if err != nil {
		return err
	}

	decision, err := r.policies.Decide(ctx, covered, node)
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

// drainedDevices names the devices of a partial drain.
func drainedDevices(drain *v1alpha1.DrainStatus) string {
	names := make([]string, 0, len(drain.Devices))
	for _, device := range drain.Devices {
		names = append(names, device.Kind+" "+device.Match)
	}

	return strings.Join(names, ", ")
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
// none, it gives Failed with no request. recheckBeforeCreate reads the Incident again before the create.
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

	if create, err := r.recheckBeforeCreate(ctx, incident, "RemediationRequest"); !create || err != nil {
		return reconcile.Result{}, err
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

// recheckBeforeCreate reads the Incident again before the create of a request of the kind kind: a RemediationRequest,
// or the ValidationRequest of a revalidation (recheckBeforeCreate of fault-remediation). It returns false when the pass
// must not go on to the create. The read is from the cache (see incidentChangedSince): an end of the quarantine, or a
// change of the failures, that the cache got during the pass stops the create. The change queues the node, and the
// next pass checks again. The quarantine stage records an uncordon or an untaint by someone else as the end of the
// quarantine, so the pass does not read the Node.
func (r *Reconciler) recheckBeforeCreate(ctx context.Context, incident *v1alpha1.Incident, kind string) (bool, error) {
	changed, err := r.incidentChangedSince(ctx, incident)
	if err != nil {
		return false, err
	}

	if changed {
		klog.FromContext(ctx).V(2).Info("The quarantine or the failures of the node changed during the pass; it "+
			"waits with no "+kind, "node", incident.Name)

		return false, nil
	}

	return true, nil
}

// incidentChangedSince reads the Incident again from the cache (viewChangedSince of fault-remediation), so it makes no
// API call. It reports a change when the Incident is gone or is another object, when the quarantine no longer holds
// the node, or when its spec has another generation. The watch brings each write to the cache, so the read sees a
// change that the cache got during the pass, for example a failure that cleared during the read of the request.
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
// fault-remediation). A request in progress waits: its next change queues the node. When the failures of the node are
// resolved, a request in progress is cancelled instead (endSession of fault-remediation), but a request that ended
// keeps its outcome. A request that succeeded gives Succeeded. A request that failed, that its plugin refused, or that
// is gone gives Failed, for example when an operator deletes it. No timer ends a remediation, as no timer ends a record
// in fault-remediation.
func (r *Reconciler) advanceRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, resolved bool) error {
	state, condition, err := r.requests.GetCRState(ctx, remediation.Request)
	if err != nil {
		return err
	}

	var remediated metav1.Condition

	switch state {
	case requests.CRStateInProgress:
		if resolved {
			_, err := r.cancelRemediation(ctx, incident, failuresResolved, false)

			return err
		}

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
