package controller

// This file is the business logic of steps 2 and 4 of a pass: it decides the quarantine of a node, and applies it to
// the Node. The status of the Incident records the quarantine in place of the quarantine annotations of the Node.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// keyEffectTaint identifies a taint of a node as the API server does: a node has at most one taint for each key and
// effect.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: keyEffectTaint
type keyEffectTaint struct {
	Key    string
	Effect string
}

// sessionActionUpdate holds the taints, the cordon and the labels of a quarantine. sessionActions returns what the
// rule that decides requires, and buildSessionActionUpdate keeps what the quarantine does not have yet.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: sessionActionUpdate
type sessionActionUpdate struct {
	taints []v1alpha1.AppliedTaint
	cordon bool
	// cordonPreExisting is true when the node already has a cordon. Only buildSessionActionUpdate sets it.
	cordonPreExisting bool
	// appliedLabels holds the label of the rule.
	appliedLabels []v1alpha1.AppliedLabel
}

// quarantineRule is the rule of the PipelinePolicies that decides the quarantine, with its quarantine section.
type quarantineRule = pipelinepolicy.Decision[v1alpha1.QuarantineSection]

// decide is step 2. It adds the quarantine section of the rule that decides to the recorded quarantine. It returns the
// quarantine that the Node and the status must have. A change is a start or a growth. With no change, a quarantine
// that holds is kept: paused, held, resumed or repaired. A rule with `enabled: false` changes no quarantine that holds.
// The decision is nil for a release, and for no quarantine. Step 4 gives the condition. While the Node is gone, decide
// returns the recorded quarantine.
//
// A deleted Incident gets the release with no rule evaluation, whatever its failures and the condition Revalidated
// say. The circuit breakers do not stop this release, and it counts nothing for them.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (*v1alpha1.QuarantineStatus, error) {
	recorded := incident.Status.Quarantine
	if incident.DeletionTimestamp != nil {
		return nil, nil
	}

	node, live, err := r.nodeForPass(ctx, incident.Name)
	if err != nil || node == nil {
		return recorded, err
	}

	if released(incident) {
		// The Incident keeps the drain, the remediation and the revalidation of the earlier failures.
		klog.FromContext(ctx).Info("A failure of the node is open after the release of its quarantine",
			"node", incident.Name)
	}

	rule, err := r.decideRule(ctx, incident, node)
	if err != nil {
		return recorded, err
	}

	q, node, changed, err := r.planQuarantine(ctx, incident, node, live, rule)
	if err != nil || node == nil {
		return recorded, err
	}

	if !changed {
		klog.FromContext(ctx).V(4).Info("No quarantine to apply", "rule", rule.Name)

		return decideWithNoChange(incident), nil
	}

	return q, nil
}

// decideWithNoChange decides a pass whose quarantine does not change. It returns no quarantine when none holds, and
// for the release of a resolved Incident that the condition Revalidated lets go. Else the quarantine holds as it is:
// step 4 pauses, holds, resumes or repairs it.
func decideWithNoChange(incident *v1alpha1.Incident) *v1alpha1.QuarantineStatus {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return nil
	}

	if step, _ := decideRelease(incident); v1alpha1.IncidentResolved(&incident.Spec) && step == releaseNow {
		return nil
	}

	return incident.Status.Quarantine
}

// execute is step 4. It compares the decision with the recorded quarantine, and acts on the Node in one Node update. It
// applies a start or a growth, or lifts the quarantine of a release. For a kept quarantine, it applies again each part
// that the Node lacks. The status of the Incident is the source of truth. It returns the condition Quarantined:
// Succeeded, Paused, Unquarantined, or Stopped for an open failure with no quarantine.
//
// While a circuit breaker is TRIPPED, a decision that changes the quarantine waits, and the condition has no type: the
// pass records nothing. A quarantine that holds still gets its repair.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) execute(ctx context.Context, incident *v1alpha1.Incident,
	decision *v1alpha1.QuarantineStatus) (metav1.Condition, time.Duration, error) {
	node, err := r.nodeForExecute(ctx, incident)
	if err != nil || node == nil {
		return metav1.Condition{}, 0, err
	}

	target, gated, err := r.targetCondition(ctx, incident, node, decision)
	if err != nil || target.Type == "" {
		return metav1.Condition{}, 0, err
	}

	if gated {
		stop, err := r.breakerStops(ctx)
		if err != nil {
			return metav1.Condition{}, 0, err
		}

		if stop {
			return metav1.Condition{}, 0, r.repairQuarantine(ctx, incident, node, decision)
		}
	}

	if err := r.applyDecision(ctx, incident, node, decision, target.Message); err != nil {
		return metav1.Condition{}, 0, err
	}

	return target, 0, nil
}

// targetCondition returns the condition Quarantined after the decision, and whether the circuit breakers stop the
// decision. A condition with no type means that the pass has nothing to do. The breakers stop the start, the growth,
// the release, the pause, the hold and the resume. They do not stop Stopped, a repair, or the release of a deleted
// Incident.
func (r *Reconciler) targetCondition(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	decision *v1alpha1.QuarantineStatus) (metav1.Condition, bool, error) {
	deleted := incident.DeletionTimestamp != nil

	switch {
	case decision == nil && !v1alpha1.QuarantineHolds(incident.Status.Conditions):
		if !hasOpenFailure(incident) {
			return metav1.Condition{}, false, nil
		}

		// The name of the rule that turns the quarantine off is only in the message, so the step evaluates the rules
		// again.
		rule, err := r.decideRule(ctx, incident, node)
		if err != nil {
			return metav1.Condition{}, false, err
		}

		return quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped, stopMessage(rule)), false,
			nil
	case decision == nil:
		message := incidentDeleted
		if !deleted {
			_, message = decideRelease(incident)
		}

		return quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, message), !deleted,
			nil
	case !equality.Semantic.DeepEqual(decision, incident.Status.Quarantine):
		// The name of the rule that decides is only in the message, so the step evaluates the rules again.
		rule, err := r.decideRule(ctx, incident, node)
		if err != nil {
			return metav1.Condition{}, false, err
		}

		return quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			quarantineMessage(rule.Name, decision)), true, nil
	default:
		condition, gated := heldCondition(incident)

		return condition, gated, nil
	}
}

// applyDecision lifts the recorded quarantine from node for a release: a nil decision while the quarantine holds. Else
// it applies the decision to node. message is the message of the condition Quarantined, for the log.
func (r *Reconciler) applyDecision(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	decision *v1alpha1.QuarantineStatus, message string) error {
	if decision != nil || !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return r.applyQuarantine(ctx, incident, node, decision, message)
	}

	if err := r.unquarantine(ctx, node, incident.Status.Quarantine); err != nil {
		return err
	}

	klog.FromContext(ctx).Info("Unquarantined node", "node", node.Name, "message", message)

	return nil
}

// applyQuarantine applies the quarantine q to node, when the Node lacks a part of it. A q that differs from the
// recorded quarantine starts or grows it: the circuit breakers count a new quarantine, and a quarantine that gets the
// cordon, before the Node update. message is the message of the condition Quarantined, for the log. A nil q applies
// nothing.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.joinOnNode
func (r *Reconciler) applyQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	q *v1alpha1.QuarantineStatus, message string) error {
	if q == nil {
		return nil
	}

	recorded := incident.Status.Quarantine
	grows := !equality.Semantic.DeepEqual(q, recorded)

	// The window of each breaker counts each node once.
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
	if grows && (recorded == nil || (q.Cordoned && !recorded.Cordoned)) {
		for _, cb := range r.breakers {
			cb.AddCordonEvent(node.Name)
		}
	}

	missing := missingParts(node, q)
	if len(missing) == 0 {
		return nil
	}

	err := r.nodes.UpdateNode(ctx, node.Name, recordedLabels(recorded), func(n *v1.Node) error {
		return nodequarantine.Apply(ctx, n, q)
	})
	if err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", node.Name, err)
	}

	logger := klog.FromContext(ctx)
	if grows {
		logger.V(2).Info("Quarantined node", "node", node.Name, "cordoned", q.Cordoned,
			"cordonPreExisting", q.CordonPreExisting, "taints", len(q.Taints), "labels", len(q.Labels),
			"message", message)
	} else {
		logger.Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name, "parts", missing)
	}

	return nil
}

// planQuarantine returns the quarantine of the rule that decides, its Node, and whether the quarantine differs from the
// recorded one. A change of a quarantine needs a snapshot of the Node from the API server. Thus for a Node of the
// cache, it reads the Node again and decides again. It returns a nil Node when the Node is gone.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.replanOnLiveNode
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.liveNode
func (r *Reconciler) planQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node, live bool,
	rule quarantineRule) (*v1alpha1.QuarantineStatus, *v1.Node, bool, error) {
	recorded := incident.Status.Quarantine

	q, changed := r.applyRule(ctx, node, recorded, rule)
	if !changed || live {
		return q, node, changed, nil
	}

	// The rules read the Node from the cache in any case, so the rule stays.
	node, err := r.nodes.GetNodeDirect(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil, nil, false, nil
	}

	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to read node %s: %w", incident.Name, err)
	}

	q, changed = r.applyRule(ctx, node, recorded, rule)

	return q, node, changed, nil
}

// decideRule returns the rule of the PipelinePolicies that decides the quarantine of the open failures of the Incident
// on node. A rule that fails to evaluate does not match, and a retry cannot fix it. Thus the stage logs the error, and
// the next rule decides, as fault-quarantine does. It returns the other errors.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchingFaults
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchActions
func (r *Reconciler) decideRule(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) (quarantineRule,
	error) {
	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Quarantine, pipelinepolicy.OpenFailures(incident),
		node)
	if err != nil && !celrule.IsEvaluationError(err) {
		return quarantineRule{}, fmt.Errorf("failed to evaluate the rules for node %s: %w", node.Name, err)
	}

	if err != nil {
		klog.FromContext(ctx).Error(err, "Rule evaluation failed", "node", node.Name)
	}

	return rule, nil
}

// applyRule adds the actions of the quarantine section of rule to the recorded quarantine. It returns the quarantine,
// and whether it differs from the recorded one. With no recorded quarantine, an enabled section starts a quarantine,
// also when the quarantine applies nothing to the node. A rule with no section, or with `enabled: false`, adds
// nothing. node can come from the informer cache, so applyRule does not change it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.applyMatches
func (r *Reconciler) applyRule(ctx context.Context, node *v1.Node, recorded *v1alpha1.QuarantineStatus,
	rule quarantineRule) (*v1alpha1.QuarantineStatus, bool) {
	if rule.Section == nil || !rule.Section.Enabled {
		return recorded, false
	}

	before := &v1alpha1.QuarantineStatus{}
	if recorded != nil {
		before = recorded
	}

	q := before.DeepCopy()
	update := r.buildSessionActionUpdate(ctx, node, q, sessionActions(rule))

	q.Taints = mergeAppliedTaints(q.Taints, update.taints)
	q.Labels = mergeAppliedLabels(q.Labels, update.appliedLabels)

	if update.cordon {
		q.Cordoned = true
		q.CordonPreExisting = update.cordonPreExisting
	}

	return q, recorded == nil || !equality.Semantic.DeepEqual(before, q)
}

// quarantineMessage names the rule that decides, and says when the quarantine q applies nothing to the node.
func quarantineMessage(rule string, q *v1alpha1.QuarantineStatus) string {
	message := "Quarantined by the rule " + rule
	if !q.Cordoned && len(q.Taints) == 0 && len(q.Labels) == 0 {
		message += ", with no change to the node"
	}

	return message
}

// stopMessage says why the stage does not quarantine the node: no rule with a quarantine section matches an open
// failure, or the rule that decides turns the quarantine off.
func stopMessage(rule quarantineRule) string {
	if rule.Section == nil {
		return "No rule of the PipelinePolicies with a quarantine section matches an open failure of the node: it is " +
			"not quarantined"
	}

	return "The rule " + rule.Name + " turns the quarantine off: the node is not quarantined"
}

// quarantineCondition returns the condition Quarantined of the Incident, with status, reason and message.
func quarantineCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, message)
}

// reconcileTaintsWithNode returns the taints of desired to apply to node. A taint that the node already has gets
// PreExisting, so the release keeps it. It drops a taint whose key and effect the node has with another value. Thus
// the quarantine does not change or remove the taint of someone else.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: reconcileTaintsWithNode
func reconcileTaintsWithNode(
	ctx context.Context, node *v1.Node, desired []v1alpha1.AppliedTaint,
) []v1alpha1.AppliedTaint {
	onNodeValue := make(map[keyEffectTaint]string, len(node.Spec.Taints))
	for _, t := range node.Spec.Taints {
		onNodeValue[keyEffectTaint{Key: t.Key, Effect: string(t.Effect)}] = t.Value
	}

	taints := make([]v1alpha1.AppliedTaint, 0, len(desired))

	for _, t := range desired {
		if value, exists := onNodeValue[keyEffectTaint{Key: t.Key, Effect: string(t.Effect)}]; exists {
			if value != t.Value {
				klog.FromContext(ctx).Info("Skipping rule taint because the node has the same taint key with another value",
					"node", node.Name, "taint", t, "nodeTaintValue", value)

				continue
			}

			t.PreExisting = true
		}

		taints = append(taints, t)
	}

	return taints
}

// sessionActions returns the actions of the quarantine section of rule: its cordon, its taint and its label. The label
// has the priority and the order of the rule, so a later rule with a lower priority does not change its value. For a
// label, a priority under 0 counts as 0.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.handleSuccessfulRuleEvaluation
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.buildRulesetsConfig
func sessionActions(rule quarantineRule) sessionActionUpdate {
	section := rule.Section
	required := sessionActionUpdate{cordon: section.Cordon != nil}

	if taint := section.Taint; taint != nil {
		required.taints = []v1alpha1.AppliedTaint{{Key: taint.Key, Value: taint.Value, Effect: taint.Effect}}
	}

	if label := section.Label; label != nil {
		required.appliedLabels = []v1alpha1.AppliedLabel{{Key: label.Key, Value: label.Value,
			Priority: max(rule.Priority, 0), Order: rule.Order}}
	}

	return required
}

// buildSessionActionUpdate returns the required actions that the quarantine q does not have yet. node can come from
// the informer cache, so the method does not change it.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.buildSessionActionUpdate
func (r *Reconciler) buildSessionActionUpdate(
	ctx context.Context,
	node *v1.Node,
	q *v1alpha1.QuarantineStatus,
	required sessionActionUpdate,
) sessionActionUpdate {
	update := sessionActionUpdate{
		taints:        sessionTaintsToAdd(ctx, node, q, required.taints),
		appliedLabels: required.appliedLabels,
	}

	addSessionCordon(node, required.cordon, q, &update)

	return update
}

// sessionTaintsToAdd returns the taints of desired whose key and effect the quarantine q does not have yet. It checks
// them against the node as reconcileTaintsWithNode does.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.sessionTaintsToAdd
func sessionTaintsToAdd(
	ctx context.Context,
	node *v1.Node,
	q *v1alpha1.QuarantineStatus,
	desired []v1alpha1.AppliedTaint,
) []v1alpha1.AppliedTaint {
	recorded := map[keyEffectTaint]bool{}

	for _, t := range q.Taints {
		recorded[keyEffectTaint{Key: t.Key, Effect: string(t.Effect)}] = true
	}

	notRecorded := make([]v1alpha1.AppliedTaint, 0, len(desired))

	for _, t := range desired {
		if recorded[keyEffectTaint{Key: t.Key, Effect: string(t.Effect)}] {
			continue
		}

		notRecorded = append(notRecorded, t)
	}

	return reconcileTaintsWithNode(ctx, node, notRecorded)
}

// addSessionCordon adds a cordon to update when the rule requires one and the quarantine q has no cordon yet. On a
// node that is already unschedulable, the cordon gets cordonPreExisting, so the release does not uncordon the node.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.addSessionCordon
func addSessionCordon(
	node *v1.Node,
	requiresCordon bool,
	q *v1alpha1.QuarantineStatus,
	update *sessionActionUpdate,
) {
	if !requiresCordon || q.Cordoned {
		return
	}

	update.cordon = true
	update.cordonPreExisting = node.Spec.Unschedulable
}

// mergeAppliedTaints merges the taints of a quarantine by key and effect, and keeps PreExisting from either side. It
// sorts the taints by key and effect, so the status of a quarantine with no change stays the same.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: mergeAppliedTaints
func mergeAppliedTaints(existingTaints, incomingTaints []v1alpha1.AppliedTaint) []v1alpha1.AppliedTaint {
	mergedByKey := make(map[keyEffectTaint]v1alpha1.AppliedTaint, len(existingTaints)+len(incomingTaints))
	for _, taints := range [][]v1alpha1.AppliedTaint{existingTaints, incomingTaints} {
		for _, taint := range taints {
			key := keyEffectTaint{Key: taint.Key, Effect: string(taint.Effect)}
			if existing, ok := mergedByKey[key]; ok {
				taint.PreExisting = existing.PreExisting || taint.PreExisting
			}

			mergedByKey[key] = taint
		}
	}

	mergedTaints := make([]v1alpha1.AppliedTaint, 0, len(mergedByKey))
	for _, taint := range mergedByKey {
		mergedTaints = append(mergedTaints, taint)
	}

	slices.SortFunc(mergedTaints, func(a, b v1alpha1.AppliedTaint) int {
		return cmp.Or(cmp.Compare(a.Key, b.Key), cmp.Compare(a.Effect, b.Effect))
	})

	return mergedTaints
}

// mergeAppliedLabels merges the labels of a quarantine by key. The label of the rule with the highest priority wins,
// and for equal priorities, the label of the later rule. It sorts the labels by key.
// NVSentinel: fault-quarantine/pkg/informer/k8s_client.go: mergeAppliedLabels
func mergeAppliedLabels(existingLabels, incomingLabels []v1alpha1.AppliedLabel) []v1alpha1.AppliedLabel {
	mergedByKey := make(map[string]v1alpha1.AppliedLabel, len(existingLabels)+len(incomingLabels))
	for _, label := range existingLabels {
		mergedByKey[label.Key] = label
	}

	for _, incoming := range incomingLabels {
		existing, ok := mergedByKey[incoming.Key]
		if ok && (existing.Priority > incoming.Priority ||
			(existing.Priority == incoming.Priority && existing.Order > incoming.Order)) {
			continue
		}

		mergedByKey[incoming.Key] = incoming
	}

	keys := make([]string, 0, len(mergedByKey))
	for key := range mergedByKey {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	mergedLabels := make([]v1alpha1.AppliedLabel, 0, len(keys))
	for _, key := range keys {
		mergedLabels = append(mergedLabels, mergedByKey[key])
	}

	return mergedLabels
}
