package controller

// This file ports the pass of fault-remediation in Kubernetes mode (nodestore_loop.go), for the first step of the
// recovery ladder. The remediation section and the condition Remediated of the Incident replace the NodeHealth section,
// the state annotation and the state label of the Node. The RemediationRequest replaces the maintenance CR, with no
// template.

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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/evaluator"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// failuresResolved says why the stage cancels a remediation when the failures of the node are resolved.
const failuresResolved = "the failures of the node are resolved"

// waitRequeue is the delay before the next pass when the stage waits for the name of a request, or for a rule set. It
// is defaultInProgressRequeueDelay of fault-remediation.
const waitRequeue = 30 * time.Second

// lowPriority is the queue priority of a pass that waits, so the nodes that need a decision come first.
var lowPriority = handler.LowPriority

// remediateNode runs one pass of the stage for the node of an Incident. The stage acts only while the quarantine holds
// the node, also while its release waits for the validation (Paused). The end of the quarantine cancels a remediation
// or a revalidation in progress (see cancel.go). The remediation needs a drain that succeeded (safety rule "Remediation
// only after a drain"). A pass writes the status at most once, at its end.
func (r *Reconciler) remediateNode(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	conditions := incident.Status.Conditions
	if !v1alpha1.QuarantineHolds(conditions) {
		return reconcile.Result{}, r.endWithQuarantine(ctx, incident)
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		return r.afterResolution(ctx, incident)
	}

	// The drain stage writes the Incident at the end of the drain, and so queues the node again.
	if v1alpha1.ConditionReason(conditions, v1alpha1.ConditionDrained) != v1alpha1.ReasonSucceeded {
		return reconcile.Result{}, nil
	}

	return r.advanceRemediation(ctx, incident)
}

// afterResolution runs the pass of a node whose failures are resolved. It cancels a Pending remediation, and a
// remediation whose request is in progress (endSession of fault-remediation). A remediation whose request ended records
// its outcome. Then step 5 revalidates the node (see revalidate.go).
func (r *Reconciler) afterResolution(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	remediation := incident.Status.Remediation
	reason := v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated)

	switch {
	case reason == v1alpha1.ReasonPending, reason == v1alpha1.ReasonInProgress && remediation == nil:
		_, err := r.cancelRemediation(ctx, incident, failuresResolved, false)

		return reconcile.Result{}, err
	case reason == v1alpha1.ReasonInProgress:
		return reconcile.Result{}, r.advanceRunning(ctx, incident, remediation, true)
	default:
		return r.revalidate(ctx, incident)
	}
}

// advanceRemediation runs the steps 2 to 4 of the pass before the failures of the node are resolved. The condition
// Remediated is the state of the remediation: a node with no decision has no condition.
func (r *Reconciler) advanceRemediation(ctx context.Context, incident *v1alpha1.Incident) (reconcile.Result, error) {
	remediation := incident.Status.Remediation
	reason := v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionRemediated)

	switch {
	case reason == "", reason == v1alpha1.ReasonCancelled, decideAgain(incident),
		// The decision writes the section with the condition, so a condition with no section needs a decision.
		(reason == v1alpha1.ReasonPending || reason == v1alpha1.ReasonInProgress) && remediation == nil:
		// After a cancel, the request of the earlier decision has the same name, and counts as the request of the new
		// decision.
		return reconcile.Result{}, r.decideRemediation(ctx, incident)
	case reason == v1alpha1.ReasonPending:
		return r.advancePending(ctx, incident, remediation)
	case reason == v1alpha1.ReasonInProgress:
		return reconcile.Result{}, r.advanceRunning(ctx, incident, remediation, false)
	default:
		return reconcile.Result{}, nil // the remediation ended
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

// decideRemediation is step 2: it decides the remediation, and records it in one write. The candidates are the open
// failures whose recovery ladder starts with an action inside the drain. With no candidate, the pass records Stopped.
// The rule sets read the live Node, as in readNodeForRuleSets of fault-remediation. The pass records nothing while the
// Node does not exist.
func (r *Reconciler) decideRemediation(ctx context.Context, incident *v1alpha1.Incident) error {
	logger := klog.FromContext(ctx)

	candidates := evaluator.Candidates(incident)
	if len(candidates) == 0 {
		logger.V(2).Info("No open failure of the node starts its recovery ladder with an action", "node",
			incident.Name)

		return r.store.RecordRemediation(ctx, incident, nil, remediatedCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "No open failure of the node starts its recovery ladder with an action: it is "+
				"not remediated"))
	}

	covered := evaluator.InsideDrain(candidates, incident.Status.Drain)
	if len(covered) == 0 {
		logger.Info("The drain does not cover the recovery of an open failure of the node", "node", incident.Name,
			"devices", incident.Status.Drain.Devices)

		return r.store.RecordRemediation(ctx, incident, nil, remediatedCondition(incident, metav1.ConditionFalse,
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
	if err := r.store.RecordRemediation(ctx, incident, remediation, condition); err != nil {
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

// advancePending is step 3: it creates the RemediationRequest of a Pending remediation, and records InProgress. It
// ports advancePending and createRequest of fault-remediation. A request from before a crash or a failed write counts
// as created. With no open failure that still needs the action (qualifyingFault), the remediation fails with no
// request.
func (r *Reconciler) advancePending(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus) (reconcile.Result, error) {
	logger := klog.FromContext(ctx)

	existing, err := r.requests.Get(ctx, remediation.Request)
	if err != nil {
		return reconcile.Result{}, err
	}

	if existing != nil {
		if !metav1.IsControlledBy(existing, incident) {
			logger.Error(kubeclient.ErrOwnerMismatch, "The remediation waits for the name of its "+
				"RemediationRequest", "node", incident.Name, "request", remediation.Request)

			return waitResult(), nil
		}

		return reconcile.Result{}, r.recordRunning(ctx, incident, remediation, existing)
	}

	target := remediationTarget(incident, remediation)

	if !evaluator.NeedsAction(incident, remediation.Action, target) {
		logger.Info("No open failure of the node needs the action of the Pending remediation; "+
			"it fails with no RemediationRequest", "node", incident.Name, "action", remediation.Action)

		return reconcile.Result{}, r.store.RecordRemediation(ctx, incident, remediation, remediatedCondition(incident,
			metav1.ConditionFalse, v1alpha1.ReasonFailed, fmt.Sprintf(
				"No open failure of the node starts its recovery ladder with %s any more", remediation.Action)))
	}

	// The remediation waits for a recorded rule set that the RemediationPolicies no longer have: it does not choose
	// another rule set.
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
	if kubeclient.IsCollision(err) {
		logger.Error(err, "The remediation waits for the name of its RemediationRequest", "node", incident.Name)

		return waitResult(), nil
	}

	if err != nil {
		return reconcile.Result{}, err
	}

	return reconcile.Result{}, r.recordRunning(ctx, incident, remediation, request)
}

// recheckBeforeCreate reads the Incident again before the create of a request of the kind kind, as recheckBeforeCreate
// of fault-remediation. It returns false when the quarantine or the failures changed during the pass: the change
// queues the node, and the next pass checks again. The pass does not read the Node: the quarantine stage ends the
// quarantine when someone else uncordons or untaints the node.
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

// incidentChangedSince reads the Incident again from the cache, with no API call, and reports whether it changed. A
// change is an Incident that is gone or is another object, another generation, or a quarantine that no longer holds
// the node. The read sees what the cache got during the pass, such as a failure that cleared. It ports
// viewChangedSince of fault-remediation.
func (r *Reconciler) incidentChangedSince(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	cur, err := r.store.Get(ctx, incident.Name)
	if err != nil {
		return false, fmt.Errorf("failed to read the Incident %s again: %w", incident.Name, err)
	}

	return cur == nil || cur.UID != incident.UID || cur.Generation != incident.Generation ||
		!v1alpha1.QuarantineHolds(cur.Status.Conditions), nil
}

// recordRunning records request, which the pass created or adopted, with the condition Remediated InProgress. It ports
// recordCreated of fault-remediation.
func (r *Reconciler) recordRunning(ctx context.Context, incident *v1alpha1.Incident,
	remediation *v1alpha1.RemediationStatus, request *v1alpha1.RemediationRequest) error {
	running := remediation.DeepCopy()
	running.StartTime = new(request.CreationTimestamp)

	return r.store.RecordRemediation(ctx, incident, running, remediatedCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, fmt.Sprintf("Waiting for the RemediationRequest %s to remediate the node with %s",
			request.Name, remediation.Action)))
}

// advanceRunning is step 4: it reads the RemediationRequest of a remediation in progress, and records its end. It ports
// advanceRunning of fault-remediation. The pass waits for the next change of a request in progress, or cancels the
// remediation when resolved is true. A request that failed, that its plugin refused, or that is gone gives Failed. No
// timer ends a remediation, as in fault-remediation.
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

	return r.store.RecordRemediation(ctx, incident, remediation, remediated)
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
	case requests.CRStateNotFound:
		return fmt.Sprintf("The RemediationRequest %s is gone", remediation.Request)
	case requests.CRStateFailed, requests.CRStateInProgress, requests.CRStateSucceeded:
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

// readLiveNode reads the Node from the API server, not from a cache. It removes the status and the managed fields, so
// the rules see the Node as the rules of the quarantine stage see it.
func (r *Reconciler) readLiveNode(ctx context.Context, nodeName string) (*corev1.Node, error) {
	node := &corev1.Node{}
	if err := r.nodes.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return nil, fmt.Errorf("failed to read node %s from the API: %w", nodeName, err)
	}

	nodecache.StripForRules(node)

	return node, nil
}

// waitResult queues the Incident again after waitRequeue, behind the nodes that need a decision.
func waitResult() reconcile.Result {
	return reconcile.Result{RequeueAfter: waitRequeue, Priority: &lowPriority}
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
