package controller

// This file is the business logic of steps 2 and 4 of a pass: it decides the quarantine of a node, and applies it to
// the Node. It ports step 2 of the pass of fault-quarantine in Kubernetes mode (nodestore_loop.go), and the decisions
// of reconciler.go. The status of the Incident records the quarantine in place of the quarantine annotations of the
// Node.

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// keyValTaint is the key and the value of a rule taint. selectRuleTaint keeps one effect for each pair.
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
type keyEffectTaint struct {
	Key    string
	Effect string
}

// selectedLabel is the value of a label, with the priority and the order of the rule set that set it.
type selectedLabel struct {
	Value    string
	Priority int32
	Order    int32
}

// sessionActionUpdate holds the taints, the cordon and the labels of a quarantine. evaluateSessionActions returns what
// the rule sets of a failure require, and buildSessionActionUpdate keeps what the quarantine does not have yet.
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
type match struct {
	entry   *v1alpha1.IncidentEntry
	actions sessionActionUpdate
}

// decision is the decision of step 2: the quarantine that the Node and the status of the Incident must have.
type decision struct {
	// node is the Node that the decision read.
	node *v1.Node
	// target is the record of the quarantine after the pass: the section and the condition Quarantined. A release has
	// no section.
	target record
	// release lifts the quarantine from the Node.
	release bool
	// grows is true when the decision starts or grows the quarantine: the section of target differs from the record.
	grows bool
	// gated is true when the decision changes the quarantine: a start, a growth, a release, a pause, a hold or a
	// resume. The circuit breakers stop such a decision, as in fault-quarantine. They never stop a repair.
	gated bool
}

// decideQuarantine is step 2. It applies the rule sets that match the open failures to the recorded quarantine. A
// quarantine that changes is a start or a growth. With no change, a quarantine that holds is released, paused, held or
// resumed, and a failure that no rule set matches gives Stopped. It returns a nil decision when the Node is gone.
func (r *Reconciler) decideQuarantine(ctx context.Context, incident *v1alpha1.Incident) (*decision, bool, error) {
	node, live, err := r.nodeForPass(ctx, incident.Name)
	if err != nil || node == nil {
		return nil, false, err
	}

	if released(incident) {
		// The Incident keeps the drain, the remediation and the revalidation of the earlier failures.
		klog.FromContext(ctx).Info("A failure of the node is open after the release of its quarantine",
			"node", incident.Name)
	}

	matches, err := r.matchActions(ctx, incident, node)
	if err != nil {
		return nil, false, err
	}

	q, node, changed, err := r.planQuarantine(ctx, incident, node, live, matches)
	if err != nil || node == nil {
		return nil, false, err
	}

	d := &decision{node: node, grows: true, gated: true,
		target: record{Section: q, Condition: quarantinedCondition(incident, quarantineMessage(matches, q))}}
	if !changed {
		klog.FromContext(ctx).V(4).Info("No quarantine to apply", "matches", len(matches))

		d = decideWithNoChange(incident, node)
	}

	if d == nil {
		return nil, false, nil
	}

	return d, d.release || d.target.ChangesFrom(incident.Status.Quarantine, incident.Status.Conditions), nil
}

// decideWithNoChange decides a pass whose quarantine does not change. A resolved Incident goes to the release. A
// paused release resumes the quarantine when a failure opens again: the condition Quarantined becomes True again.
// Else the quarantine holds as it is, and step 4 applies again the parts that the Node lacks. With no quarantine, the
// decision is Stopped when a failure is open, and nil when there is nothing to do.
func decideWithNoChange(incident *v1alpha1.Incident, node *v1.Node) *decision {
	conditions := incident.Status.Conditions

	if !v1alpha1.QuarantineHolds(conditions) {
		if !hasOpenFailure(incident) {
			return nil
		}

		return &decision{node: node, target: record{Condition: quarantineCondition(incident, metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "No rule of the QuarantinePolicies matches an open failure of the node: it is not "+
				"quarantined")}}
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		return releaseDecision(incident, node)
	}

	if meta.IsStatusConditionFalse(conditions, v1alpha1.ConditionQuarantined) {
		return &decision{node: node, gated: true, target: record{Section: incident.Status.Quarantine,
			Condition: quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"A failure of the node is open again: the quarantine holds")}}
	}

	return &decision{node: node, target: record{Section: incident.Status.Quarantine,
		Condition: *meta.FindStatusCondition(conditions, v1alpha1.ConditionQuarantined)}}
}

// executeQuarantine is step 4. It applies the decision to the Node in one Node update, and returns the record of the
// decision when it differs from the status. A quarantine also applies again each part that the Node lacks: the
// status of the Incident is the source of truth. While a circuit breaker is TRIPPED, a decision that changes the
// quarantine waits, but a quarantine that holds still gets its repair.
func (r *Reconciler) executeQuarantine(ctx context.Context, incident *v1alpha1.Incident,
	d *decision) (stage.Execution[record], error) {
	if d == nil {
		return stage.Execution[record]{}, nil
	}

	if d.gated {
		stop, err := r.breakerStops(ctx)
		if err != nil {
			return stage.Execution[record]{}, err
		}

		if stop {
			return stage.Execution[record]{}, r.repairQuarantine(ctx, incident, d)
		}
	}

	if d.release {
		if err := r.unquarantine(ctx, d.node, incident.Status.Quarantine); err != nil {
			return stage.Execution[record]{}, err
		}

		klog.FromContext(ctx).Info("Unquarantined node", "node", d.node.Name, "message", d.target.Condition.Message)

		return stage.Changed(d.target), nil
	}

	if err := r.applyQuarantine(ctx, incident, d); err != nil {
		return stage.Execution[record]{}, err
	}

	if !d.target.ChangesFrom(incident.Status.Quarantine, incident.Status.Conditions) {
		return stage.Execution[record]{}, nil
	}

	return stage.Changed(d.target), nil
}

// applyQuarantine applies the quarantine of the decision to its Node, when the Node lacks a part of it. The circuit
// breakers count a new quarantine, and a quarantine that gets the cordon, before the Node update. It ports startOnNode
// and joinOnNode of fault-quarantine.
func (r *Reconciler) applyQuarantine(ctx context.Context, incident *v1alpha1.Incident, d *decision) error {
	q, node := d.target.Section, d.node
	if q == nil {
		return nil
	}

	if recorded := incident.Status.Quarantine; d.grows && (recorded == nil || (q.Cordoned && !recorded.Cordoned)) {
		r.recordCordonEvent(node.Name)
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
	if d.grows {
		logger.V(2).Info("Quarantined node", "node", node.Name, "cordoned", q.Cordoned,
			"cordonPreExisting", q.CordonPreExisting, "taints", len(q.Taints), "labels", len(q.Labels),
			"message", d.target.Condition.Message)
	} else {
		logger.Info("Applied the quarantine again: the node lacked a part of it", "node", node.Name, "parts", missing)
	}

	return nil
}

// planQuarantine returns the quarantine of the matches, its Node, and whether the quarantine differs from the recorded
// one. A change of a quarantine needs a snapshot of the Node from the API server, as in fault-quarantine. Thus for a
// Node of the cache, it reads the Node again and decides again. It returns a nil Node when the Node is gone.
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

// quarantinedCondition returns the condition Quarantined of a quarantine of the Incident.
func quarantinedCondition(incident *v1alpha1.Incident, message string) metav1.Condition {
	return quarantineCondition(incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, message)
}

// quarantineCondition returns the condition Quarantined of the Incident, with status, reason and message.
func quarantineCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	return v1alpha1.StageCondition(incident, v1alpha1.ConditionQuarantined, status, reason, message)
}

// selectRuleLabel keeps for the key of candidate the value of the rule set with the highest priority. For equal
// priorities, the later rule set wins. It ports selectRuleLabel of fault-quarantine.
func selectRuleLabel(selected map[string]selectedLabel, candidate v1alpha1.QuarantineLabel, priority, order int32) {
	current, exists := selected[candidate.Key]
	if exists && (current.Priority > priority || (current.Priority == priority && current.Order > order)) {
		return
	}

	selected[candidate.Key] = selectedLabel{Value: candidate.Value, Priority: priority, Order: order}
}

// selectRuleTaint keeps for the key and the value of candidate the effect of the rule set with the highest priority.
// For equal priorities, the later rule set wins. It ports updateTaintMaps of fault-quarantine.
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
// error. It ports evaluateRulesets of fault-quarantine.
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

		if taint := ruleSet.rule.Taint; taint != nil {
			selectRuleTaint(taints, *taint, ruleSet.mergePriority(), ruleSet.order)
		}

		if label := ruleSet.rule.Label; label != nil {
			selectRuleLabel(labels, *label, ruleSet.mergePriority(), ruleSet.order)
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
