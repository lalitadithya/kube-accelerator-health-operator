package controller

// This file is the business logic of steps 2 and 4 of a pass: it decides the quarantine of a node, and applies it to
// the Node. The status of the Incident records the quarantine in place of the quarantine annotations of the Node.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// keyValTaint is the key and the value of a rule taint. selectRuleTaint keeps one effect for each pair.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: keyValTaint
type keyValTaint struct {
	Key   string
	Value string
}

// selectedTaint is the effect of a taint, with the priority and the order of the rule set that set it.
type selectedTaint struct {
	Effect   string
	Priority int32
	Order    int32
}

// keyEffectTaint identifies a taint of a node as the API server does: a node has at most one taint for each key and
// effect.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: keyEffectTaint
type keyEffectTaint struct {
	Key    string
	Effect string
}

// selectedLabel is the value of a label, with the priority and the order of the rule set that set it.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: selectedLabel
type selectedLabel struct {
	Value    string
	Priority int32
	Order    int32
}

// sessionActionUpdate holds the taints, the cordon and the labels of a quarantine. evaluateSessionActions returns what
// the rule sets of a failure require, and buildSessionActionUpdate keeps what the quarantine does not have yet.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: sessionActionUpdate
type sessionActionUpdate struct {
	taints []v1alpha1.AppliedTaint
	cordon bool
	// cordonPreExisting is true when the node already has a cordon. Only buildSessionActionUpdate sets it.
	cordonPreExisting bool
	// appliedLabels holds the rule labels that the rule sets select.
	appliedLabels []v1alpha1.AppliedLabel
	// matched holds the names of the rule sets that match. Only evaluateSessionActions sets it.
	matched []string
}

// match is an open failure that a rule set matches, with the actions of the rule sets that match the failure.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: match
type match struct {
	entry   *v1alpha1.IncidentEntry
	actions sessionActionUpdate
}

// decide is step 2. It applies the rule sets that match the open failures to the recorded quarantine. It returns the
// quarantine section that the Node and the status must have. A quarantine that changes is a start or a growth. With no
// change, a quarantine that holds is kept: paused, held, resumed or repaired. The decision is nil for the release of a
// quarantine that holds, and for no quarantine. The decision has no condition: step 4 gives it. While the Node is gone,
// it returns the recorded quarantine.
//
// A deleted Incident gets the release, whatever its failures and the condition Revalidated say, with no rule
// evaluation. The circuit breakers do not stop this release, and it counts nothing for them, as for a repair. The
// deletion is an action on the Incident, the source of truth, and step 4 applies it to the Node.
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

	matches, err := r.matchActions(ctx, incident, node)
	if err != nil {
		return recorded, err
	}

	q, node, changed, err := r.planQuarantine(ctx, incident, node, live, matches)
	if err != nil || node == nil {
		return recorded, err
	}

	if !changed {
		klog.FromContext(ctx).V(4).Info("No quarantine to apply", "matches", len(matches))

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
	node, _, err := r.nodeForPass(ctx, incident.Name)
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

		return quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"No rule of the QuarantinePolicies matches an open failure of the node: it is not quarantined"), false, nil
	case decision == nil:
		message := incidentDeleted
		if !deleted {
			_, message = decideRelease(incident)
		}

		return quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined, message), !deleted,
			nil
	case !equality.Semantic.DeepEqual(decision, incident.Status.Quarantine):
		// The names of the rule sets that match are only in the message, so the step evaluates the rule sets again.
		matches, err := r.matchActions(ctx, incident, node)
		if err != nil {
			return metav1.Condition{}, false, err
		}

		return quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			quarantineMessage(matches, decision)), true, nil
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

	err := r.nodes.UpdateNode(WithNodeUID(ctx, node.UID), node.Name, func(n *v1.Node) error {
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

// planQuarantine returns the quarantine of the matches, its Node, and whether the quarantine differs from the recorded
// one. A change of a quarantine needs a snapshot of the Node from the API server. Thus for a Node of the cache, it
// reads the Node again and decides again. It returns a nil Node when the Node is gone.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.replanOnLiveNode
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.liveNode
func (r *Reconciler) planQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node, live bool,
	matches []match) (*v1alpha1.QuarantineStatus, *v1.Node, bool, error) {
	recorded := incident.Status.Quarantine

	q, changed := r.applyMatches(ctx, node, recorded, matches)
	if !changed || live {
		return q, node, changed, nil
	}

	// The rules read the Node from the cache in any case, so the matches stay.
	node, err := r.nodes.GetNodeDirect(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil, nil, false, nil
	}

	if err != nil {
		return nil, nil, false, fmt.Errorf("failed to read node %s: %w", incident.Name, err)
	}

	q, changed = r.applyMatches(ctx, node, recorded, matches)

	return q, node, changed, nil
}

// matchActions evaluates the rule sets for each open failure of the Incident, and returns the failures that a rule set
// matches, with their actions. It returns an error that a retry can fix before any update, so a later pass applies
// all the actions of the failure together.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchingFaults
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchActions
func (r *Reconciler) matchActions(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) ([]match, error) {
	var matches []match

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue // only open failures quarantine a node
		}

		actions, err := r.evaluateSessionActions(ctx, ruleset.Input{Entry: entry, Node: node})
		if err != nil && !celrule.IsEvaluationError(err) {
			return nil, fmt.Errorf("failed to evaluate the rule sets for node %s: %w", node.Name, err)
		}

		if len(actions.matched) > 0 {
			matches = append(matches, match{entry: entry, actions: actions})
		}
	}

	return matches, nil
}

// applyMatches adds the actions of the matches to the recorded quarantine, in the order of the Incident.
// It returns the quarantine, and whether it differs from the recorded one. A new quarantine records the UID of its
// Node, so it differs from no quarantine even when it applies nothing to the node. node can come from the informer
// cache, so applyMatches does not change it.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.applyMatches
func (r *Reconciler) applyMatches(
	ctx context.Context, node *v1.Node, recorded *v1alpha1.QuarantineStatus, matches []match,
) (*v1alpha1.QuarantineStatus, bool) {
	before := &v1alpha1.QuarantineStatus{}
	if recorded != nil {
		before = recorded
	}

	q := before.DeepCopy()

	for _, m := range matches {
		update := r.buildSessionActionUpdate(ctx, node, q, m.actions)

		q.Taints = mergeAppliedTaints(q.Taints, update.taints)
		q.Labels = mergeAppliedLabels(q.Labels, update.appliedLabels)

		if update.cordon {
			q.Cordoned = true
			q.CordonPreExisting = update.cordonPreExisting
		}
	}

	if q.NodeUID == "" && (recorded != nil || len(matches) > 0) {
		q.NodeUID = node.UID
	}

	return q, !equality.Semantic.DeepEqual(before, q)
}

// quarantineMessage names the rule sets that match, and says when the quarantine q applies nothing to the node.
func quarantineMessage(matches []match, q *v1alpha1.QuarantineStatus) string {
	var names []string

	for _, m := range matches {
		for _, name := range m.actions.matched {
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
	}

	slices.Sort(names)

	message := "Quarantined by the rules " + strings.Join(names, ", ")
	if !q.Cordoned && len(q.Taints) == 0 && len(q.Labels) == 0 {
		message += ", with no change to the node"
	}

	return message
}

// quarantineCondition returns the condition Quarantined of the Incident, with status, reason and message.
func quarantineCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, message)
}

// selectRuleLabel keeps for the key of candidate the value of the rule set with the highest priority. For equal
// priorities, the later rule set wins.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: selectRuleLabel
func selectRuleLabel(selected map[string]selectedLabel, candidate v1alpha1.QuarantineLabel, priority, order int32) {
	current, exists := selected[candidate.Key]
	if exists && (current.Priority > priority || (current.Priority == priority && current.Order > order)) {
		return
	}

	selected[candidate.Key] = selectedLabel{Value: candidate.Value, Priority: priority, Order: order}
}

// selectRuleTaint keeps for the key and the value of candidate the effect of the rule set with the highest priority.
// For equal priorities, the later rule set wins.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.updateTaintMaps
func selectRuleTaint(selected map[keyValTaint]selectedTaint, candidate v1.Taint, priority, order int32) {
	keyVal := keyValTaint{Key: candidate.Key, Value: candidate.Value}

	current, exists := selected[keyVal]
	if exists && (current.Priority > priority || (current.Priority == priority && current.Order >= order)) {
		return
	}

	selected[keyVal] = selectedTaint{Effect: string(candidate.Effect), Priority: priority, Order: order}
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

// evaluateSessionActions evaluates each rule set against the failure, and returns the actions of the rule sets that
// match. The cordon of any of them applies. For each taint and each label, selectRuleTaint and selectRuleLabel keep
// the rule set with the highest priority. A rule set that fails to evaluate does not match, and the method returns its
// error.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateSessionActions
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateRulesets
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.handleSuccessfulRuleEvaluation
func (r *Reconciler) evaluateSessionActions(ctx context.Context, input ruleset.Input) (sessionActionUpdate, error) {
	matching, evaluationErr := r.ruleSets.Matching(input)
	if evaluationErr != nil {
		klog.FromContext(ctx).Error(evaluationErr, "Rule evaluation failed", "node", klog.KObj(input.Node),
			"type", input.Entry.Type)
	}

	taints := map[keyValTaint]selectedTaint{}
	labels := map[string]selectedLabel{}

	var required sessionActionUpdate

	for _, ruleSet := range matching {
		required.matched = append(required.matched, ruleSet.name)

		if ruleSet.rule.Cordon {
			required.cordon = true
		}

		// For a taint or a label of another rule set, a priority under 0 counts as 0.
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.buildRulesetsConfig
		priority := max(ruleSet.rule.Priority, 0)

		if taint := ruleSet.rule.Taint; taint != nil {
			selectRuleTaint(taints, *taint, priority, ruleSet.order)
		}

		if label := ruleSet.rule.Label; label != nil {
			selectRuleLabel(labels, *label, priority, ruleSet.order)
		}
	}

	for keyVal, selected := range taints {
		required.taints = append(required.taints, v1alpha1.AppliedTaint{
			Key:    keyVal.Key,
			Value:  keyVal.Value,
			Effect: v1.TaintEffect(selected.Effect),
		})
	}

	for key, selected := range labels {
		required.appliedLabels = append(required.appliedLabels, v1alpha1.AppliedLabel{
			Key:      key,
			Value:    selected.Value,
			Priority: selected.Priority,
			Order:    selected.Order,
		})
	}

	slices.Sort(required.matched)

	return required, evaluationErr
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

// addSessionCordon adds a cordon to update when the rule sets require one and the quarantine q has no cordon yet. On a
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
