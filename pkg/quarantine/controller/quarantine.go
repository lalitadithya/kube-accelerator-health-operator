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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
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

// decision is the decision of step 2: the quarantine section and the condition Quarantined that step 5 records, and the
// change of the Node that step 4 makes. A condition with no type records nothing: a circuit breaker stops the decision,
// or the policy stops the quarantine. Step 4 applies the decision as it is, and checks nothing again.
type decision struct {
	quarantine *v1alpha1.QuarantineStatus
	condition  metav1.Condition
	// node is the Node of the pass, with the labels of the recorded quarantine that it has. labels are the keys of
	// these labels: the Node update starts from the live Node when the cache lacks one of them.
	node   *v1.Node
	labels []string
	// apply is the quarantine that step 4 applies to the Node, and absent are the parts of it that the Node lacks.
	// grows is true for a start or a growth, and counts is true when the circuit breakers count it: a new quarantine,
	// or a quarantine that gets the cordon.
	apply         *v1alpha1.QuarantineStatus
	absent        []string
	grows, counts bool
	// lift is the recorded quarantine that step 4 lifts from the Node at the release.
	lift *v1alpha1.QuarantineStatus
	// gated is true for a decision that the circuit breakers can stop.
	gated bool
}

// decide is step 2. It adds the quarantine section of the rule that decides to the recorded quarantine. A change is a
// start or a growth. With no change, a quarantine that holds is kept: paused, held, resumed or repaired (see
// decideWithNoChange). A rule with `enabled: false` changes no quarantine that holds. The decision has no quarantine
// for a release, and for no quarantine. It has the condition Quarantined and the change of the Node: the parts that
// the Node does not have, or the release. While the Node is gone, the decision keeps the recorded quarantine and
// records nothing.
//
// A deleted Incident gets the release with no rule evaluation, whatever its failures and the condition Revalidated
// say. The circuit breakers do not stop this release, and it counts nothing for them. They can stop the other changes
// (see gate).
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.planPass
func (r *Reconciler) decide(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	recorded := incident.Status.Quarantine
	if incident.DeletionTimestamp != nil {
		return r.decideDeleted(ctx, incident)
	}

	node, live, err := r.nodeForPass(ctx, incident.Name)
	if err != nil || node == nil {
		return decision{quarantine: recorded}, err
	}

	logReopened(ctx, incident)

	rule, err := r.decideRule(incident, node)
	if err != nil {
		return decision{quarantine: recorded}, err
	}

	q, node, changed, err := r.planQuarantine(ctx, incident, node, live, rule)
	if err != nil || node == nil {
		return decision{quarantine: recorded}, err
	}

	if changed {
		return r.withNode(ctx, incident, node, grown(incident, rule, q))
	}

	klog.FromContext(ctx).V(4).Info("No quarantine to apply", "rule", rule.Name)

	d, err := r.decideWithNoChange(incident, node)
	if err != nil {
		return decision{quarantine: recorded}, err
	}

	return r.withNode(ctx, incident, node, d)
}

// grown returns the decision of a start or a growth of the quarantine q of rule. The circuit breakers count a new
// quarantine, and a quarantine that gets the cordon.
func grown(incident *v1alpha1.Incident, rule quarantineRule, q *v1alpha1.QuarantineStatus) decision {
	recorded := incident.Status.Quarantine

	return decision{quarantine: q, condition: quarantineCondition(incident, metav1.ConditionTrue,
		v1alpha1.ReasonSucceeded, quarantineMessage(rule.Name, q)), apply: q, grows: true,
		counts: recorded == nil || (q.Cordoned && !recorded.Cordoned), gated: true}
}

// logReopened logs a failure that opens after the release of the quarantine. The Incident keeps the drain, the
// remediation and the revalidation of the earlier failures.
func logReopened(ctx context.Context, incident *v1alpha1.Incident) {
	if released(incident) && hasOpenFailure(incident) {
		klog.FromContext(ctx).Info("A failure of the node is open after the release of its quarantine",
			"node", incident.Name)
	}
}

// decideDeleted decides the release of a deleted Incident. Step 1 lets the pass go on only while the quarantine holds.
func (r *Reconciler) decideDeleted(ctx context.Context, incident *v1alpha1.Incident) (decision, error) {
	node, _, err := r.nodeForPass(ctx, incident.Name)
	if err != nil || node == nil {
		return decision{quarantine: incident.Status.Quarantine}, err
	}

	return r.withNode(ctx, incident, node, decision{condition: quarantineCondition(incident, metav1.ConditionFalse,
		v1alpha1.ReasonUnquarantined, incidentDeleted), lift: incident.Status.Quarantine})
}

// decideWithNoChange decides a pass whose quarantine does not change. With no quarantine that holds, see
// idleDecision: while a failure is open, the policy stops the quarantine, and the stage writes nothing. The release of
// a resolved Incident that the condition Revalidated lets go lifts the recorded quarantine. Else the quarantine holds
// as it is: its condition pauses, holds or resumes it (see heldCondition), and step 4 repairs it.
func (r *Reconciler) decideWithNoChange(incident *v1alpha1.Incident, node *v1.Node) (decision, error) {
	recorded := incident.Status.Quarantine

	switch {
	case !v1alpha1.QuarantineHolds(incident.Status.Conditions) && !hasOpenFailure(incident):
		return r.idleDecision(incident, node)
	case !v1alpha1.QuarantineHolds(incident.Status.Conditions):
		return decision{}, nil
	}

	if v1alpha1.IncidentResolved(&incident.Spec) {
		if step, message := decideRelease(incident); step == releaseNow {
			return decision{condition: quarantineCondition(incident, metav1.ConditionFalse,
				v1alpha1.ReasonUnquarantined, message), lift: recorded, gated: true}, nil
		}
	}

	condition, gated := heldCondition(incident)

	return decision{quarantine: recorded, condition: condition, apply: recorded, gated: gated}, nil
}

// idleDecision decides for a node with no quarantine that holds and no open failure. A condition of the stage, such
// as Unquarantined after the release or Skipped, gets the new generation. A resolved Incident whose quarantine never
// applied gets Skipped, when its policy turns the quarantine on for the failures, the resolved ones too. Else the
// stage writes nothing.
func (r *Reconciler) idleDecision(incident *v1alpha1.Incident, node *v1.Node) (decision, error) {
	if current := stage.CurrentCondition(incident, v1alpha1.ConditionQuarantined); current.Type != "" {
		return decision{condition: current}, nil
	}

	if !v1alpha1.IncidentResolved(&incident.Spec) {
		return decision{}, nil
	}

	rule, err := r.decideRuleOn(pipelinepolicy.AllFailures(incident), node)
	if err != nil || rule.Section == nil || !rule.Section.Enabled {
		return decision{}, err
	}

	return decision{condition: quarantineCondition(incident, metav1.ConditionFalse, v1alpha1.ReasonSkipped,
		"The failures of the node were resolved before the quarantine applied")}, nil
}

// withNode completes the decision d with the Node of step 4: node with the labels of the recorded quarantine that the
// Node has (see withRecordedLabels), and the parts of the quarantine that the Node lacks. Before that, the circuit
// breakers can stop d (see gate). While the Node is gone, the decision keeps the recorded quarantine and records
// nothing.
func (r *Reconciler) withNode(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	d decision) (decision, error) {
	recorded := incident.Status.Quarantine

	d, err := r.gate(ctx, incident, d)
	if err != nil {
		return decision{quarantine: recorded}, err
	}

	d.labels = recordedLabels(recorded)

	if d.node, err = r.nodes.withRecordedLabels(ctx, node, d.labels); err != nil || d.node == nil {
		return decision{quarantine: recorded}, err
	}

	if d.apply != nil {
		d.absent = missingParts(d.node, d.apply)
	}

	return d, nil
}

// gate applies the circuit breakers to a decision that they can stop: the start, the growth, the release, the pause,
// the hold and the resume. They do not stop Skipped, a repair, a condition that does not change, or the release of a
// deleted Incident. While a breaker is TRIPPED, the decision waits: the condition has no type, so the pass records
// nothing, and the stages after the quarantine wait. Step 4 then only repairs a quarantine that holds: it never
// applies a start or a growth that the breaker stops. A release gets no repair.
func (r *Reconciler) gate(ctx context.Context, incident *v1alpha1.Incident, d decision) (decision, error) {
	if !d.gated {
		return d, nil
	}

	stop, err := r.breakerStops(ctx)
	if err != nil || !stop {
		return d, err
	}

	recorded := incident.Status.Quarantine
	repair := decision{quarantine: recorded}

	if d.quarantine != nil && recorded != nil && v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		repair.apply = recorded
	}

	return repair, nil
}

// execute is step 4. It applies the decision to the Node as it is, in one Node update: the release of the recorded
// quarantine, or the parts of the quarantine that the Node lacks. The status of the Incident is the source of truth.
// Before the Node update, the circuit breakers count a new quarantine, and a quarantine that gets the cordon. It
// returns the condition of the decision.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.runSteps2And3
func (r *Reconciler) execute(ctx context.Context, d decision) (metav1.Condition, time.Duration, error) {
	if d.counts {
		// The window of each breaker counts each node once.
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
		for _, cb := range r.breakers {
			cb.AddCordonEvent(d.node.Name)
		}
	}

	switch {
	case d.lift != nil:
		if err := r.unquarantine(ctx, d.node, d.lift); err != nil {
			return metav1.Condition{}, 0, err
		}

		klog.FromContext(ctx).Info("Unquarantined node", "node", d.node.Name, "message", d.condition.Message)
	case len(d.absent) > 0:
		if err := r.applyQuarantine(ctx, d); err != nil {
			return metav1.Condition{}, 0, err
		}
	}

	return d.condition, 0, nil
}

// applyQuarantine applies the quarantine of the decision d to the Node in one Node update: a start or a growth, or the
// repair of a quarantine that holds. The message of the condition goes to the log.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.startOnNode
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.joinOnNode
func (r *Reconciler) applyQuarantine(ctx context.Context, d decision) error {
	q := d.apply

	err := r.nodes.UpdateNode(ctx, d.node.Name, d.labels, func(n *v1.Node) error {
		return nodequarantine.Apply(ctx, n, q)
	})
	if err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", d.node.Name, err)
	}

	logger := klog.FromContext(ctx)
	if d.grows {
		logger.V(2).Info("Quarantined node", "node", d.node.Name, "cordoned", q.Cordoned,
			"cordonPreExisting", q.CordonPreExisting, "taints", len(q.Taints), "labels", len(q.Labels),
			"message", d.condition.Message)
	} else {
		countRepairs(d.absent)
		logger.Info("Applied the quarantine again: the node lacked a part of it", "node", d.node.Name,
			"parts", d.absent)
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
// on node. A rule that fails to evaluate could have won, so the stage decides nothing, and the pass returns the error.
// The pass fails until the PipelinePolicies or the failures change. The condition Quarantined keeps its older
// generation, and the stages after the quarantine wait. fault-quarantine lets the next rule decide instead.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchingFaults
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.matchActions
func (r *Reconciler) decideRule(incident *v1alpha1.Incident, node *v1.Node) (quarantineRule, error) {
	return r.decideRuleOn(pipelinepolicy.OpenFailures(incident), node)
}

// decideRuleOn returns the rule of the PipelinePolicies that decides the quarantine of failures on node.
func (r *Reconciler) decideRuleOn(failures []*v1alpha1.IncidentEntry, node *v1.Node) (quarantineRule, error) {
	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Quarantine, failures, node)
	if err != nil {
		return quarantineRule{}, fmt.Errorf("failed to evaluate the rules for node %s: %w", node.Name, err)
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
// has the priority and the order of the rule, so a later rule with a lower priority does not change its value. A
// priority under 0 stays as it is, as in the order of the rules: fault-quarantine counts it as 0.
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
			Priority: rule.Priority, Order: rule.Order}}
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
