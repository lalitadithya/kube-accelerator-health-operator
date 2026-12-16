package controller

// This file starts and grows the quarantine of a node. It ports step 2 of the pass of fault-quarantine in Kubernetes
// mode (nodestore_loop.go), and the decisions of reconciler.go. The status of the Incident records the quarantine in
// place of the quarantine annotations of the Node.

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
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodequarantine"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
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

// match is an open failure that a rule set matches. It holds the actions of the rule sets that match the failure, and
// the tests of the RemediationPolicy rules that match it.
type match struct {
	entry   *v1alpha1.IncidentEntry
	actions sessionActionUpdate
	tests   []string
}

// maxTests is the maximum number of tests of a quarantine, and of a ValidationRequest.
const maxTests = 16

// quarantineIncident runs a pass of Kubernetes mode for one Incident. Step 1 ends the quarantine of a Node that is
// gone, or that someone else uncordoned or untainted. Step 2 applies to the Node the actions of the rule sets that
// match the open failures. Step 3 releases the node of a resolved Incident. A pass writes the Incident at most once,
// and a pass with no work writes nothing.
//
// The finalizer of the stage keeps the Incident until its quarantine ends. A pass adds it before the first change of
// the Node, and removes it when no quarantine holds the node. The TTL controller of the router deletes the Incident.
func (r *Reconciler) quarantineIncident(ctx context.Context, incident *v1alpha1.Incident) error {
	if done, err := r.passAfterEnd(ctx, incident); done {
		return err
	}

	node, live, err := r.nodeOfIncident(ctx, incident)
	if err != nil {
		return err
	}

	// Step 1 ends the quarantine of a Node that is gone, and changes no Node.
	if gone := nodeGone(incident, node); gone != "" {
		return r.endForDeletedNode(ctx, incident, gone)
	}

	// With no Node, or for a deleted Incident with no quarantine, no quarantine starts.
	if node == nil || (incident.DeletionTimestamp != nil && !v1alpha1.QuarantineHolds(incident.Status.Conditions)) {
		return r.dropFinalizer(ctx, incident)
	}

	// Step 1 also ends a quarantine that someone else uncordoned or untainted. nodeForPass returns a Node with each
	// write of this stage, so a lag of the cache does not look like such a change.
	lost, err := r.manualChange(ctx, incident, node)
	if err != nil {
		return err
	}

	if lost != "" {
		return r.cancelQuarantine(ctx, incident, lost)
	}

	return r.applyRuleSets(ctx, incident, node, live)
}

// passAfterEnd runs the pass of an Incident whose quarantine ended, and reports whether the pass ends there. After a
// release, a new failure starts a new quarantine. A quarantine that ended before its release stays ended while a
// failure is open. It becomes a release when no failure is open.
func (r *Reconciler) passAfterEnd(ctx context.Context, incident *v1alpha1.Incident) (bool, error) {
	logger := klog.FromContext(ctx)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if released(incident) {
		if resolved {
			logger.V(4).Info("The quarantine of the node was released")

			return true, r.dropFinalizer(ctx, incident)
		}

		// A failure after the release starts a new quarantine. The Incident keeps the drain, the remediation and the
		// revalidation of the earlier failures.
		logger.Info("A failure of the node is open after the release of its quarantine", "node", incident.Name)
	}

	if !ended(incident) {
		return false, nil
	}

	// After the deletion of the Node, the release waits until the remediation stage records the end of its requests.
	if resolved && !requestsInFlight(incident) {
		return true, r.recordQuarantineCondition(ctx, incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined,
			"The failures of the node are resolved, after "+v1alpha1.QuarantineEnd(incident.Status.Conditions))
	}

	logger.V(4).Info("The quarantine of the node ended", "reason",
		v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined))

	return true, r.dropFinalizer(ctx, incident)
}

// nodeOfIncident returns the Node of the Incident, as nodeForPass does. The cache can still have the earlier Node after
// someone created a new Node with the name. Thus it reads a Node with another UID again from the API server.
func (r *Reconciler) nodeOfIncident(ctx context.Context, incident *v1alpha1.Incident) (*v1.Node, bool, error) {
	node, live, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return nil, false, err
	}

	if live || nodeGone(incident, node) != nodeReplaced {
		return node, live, nil
	}

	node, err = r.nodes.GetNodeDirect(ctx, incident.Name)
	if apierrors.IsNotFound(err) {
		return nil, true, nil
	}

	if err != nil {
		return nil, true, fmt.Errorf("failed to read node %s: %w", incident.Name, err)
	}

	return node, true, nil
}

// applyRuleSets runs step 2 of a pass: it applies to the Node the actions of the rule sets that match the open
// failures. A pass with no change goes on with endPassWithNoChange.
func (r *Reconciler) applyRuleSets(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node, live bool) error {
	matches, err := r.matchActions(ctx, incident, node)
	if err != nil {
		return err
	}

	q, node, changed, err := r.planQuarantine(ctx, incident, node, live, matches)
	if err != nil || node == nil {
		return err
	}

	if !changed {
		return r.endPassWithNoChange(ctx, incident, node, len(matches))
	}

	// Step 2 waits while a circuit breaker is TRIPPED.
	if stop, err := r.breakerStops(ctx); stop {
		return err
	}

	// The finalizer comes before the first change of the Node, so a deleted Incident leaves no quarantine on the Node.
	// The next pass applies the quarantine.
	if !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return r.addFinalizer(ctx, incident)
	}

	return r.writeQuarantine(ctx, incident, node, matches, q)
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

// endPassWithNoChange ends a pass whose quarantine does not change. A quarantine that holds goes on with
// releaseOrResume. With no quarantine, the pass removes the finalizer, or records that no rule set matches.
func (r *Reconciler) endPassWithNoChange(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node,
	matches int) error {
	klog.FromContext(ctx).V(4).Info("No quarantine to apply", "matches", matches)

	if v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return r.releaseOrResume(ctx, incident, node)
	}

	if controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return r.dropFinalizer(ctx, incident)
	}

	return r.recordStopped(ctx, incident)
}

// writeQuarantine applies the quarantine q to the Node, and then records it with the condition Quarantined True. The
// circuit breakers count a new quarantine, and a quarantine that gets the cordon, before the Node update. It ports
// startOnNode and joinOnNode of fault-quarantine.
func (r *Reconciler) writeQuarantine(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node, matches []match,
	q *v1alpha1.QuarantineStatus) error {
	if recorded := incident.Status.Quarantine; recorded == nil || (q.Cordoned && !recorded.Cordoned) {
		r.recordCordonEvent(node.Name)
	}

	err := r.nodes.UpdateNode(WithNodeUID(ctx, node.UID), node.Name, func(n *v1.Node) error {
		return nodequarantine.Apply(ctx, n, q)
	})
	if err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", node.Name, err)
	}

	condition := quarantinedCondition(incident, quarantineMessage(matches, q))
	if err := r.store.RecordQuarantine(ctx, incident, q, condition); err != nil {
		return fmt.Errorf("failed to record the quarantine of node %s: %w", node.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Quarantined node", "node", node.Name, "cordoned", q.Cordoned,
		"cordonPreExisting", q.CordonPreExisting, "taints", len(q.Taints), "labels", len(q.Labels),
		"message", condition.Message)

	return nil
}

// recordStopped records the condition Quarantined False with the reason Stopped: no rule set matches an open failure
// of the Incident. It writes nothing when no failure is open.
func (r *Reconciler) recordStopped(ctx context.Context, incident *v1alpha1.Incident) error {
	if !slices.ContainsFunc(incident.Spec.Incidents, func(entry v1alpha1.IncidentEntry) bool {
		return entry.Status == metav1.ConditionTrue
	}) {
		return nil
	}

	return r.recordQuarantineCondition(ctx, incident, metav1.ConditionFalse, v1alpha1.ReasonStopped,
		"No rule of the QuarantinePolicies matches an open failure of the node: it is not quarantined")
}

// addFinalizer adds the finalizer of the stage to the Incident, before the first change of its Node.
func (r *Reconciler) addFinalizer(ctx context.Context, incident *v1alpha1.Incident) error {
	if err := r.store.SetQuarantineFinalizer(ctx, incident, true); err != nil {
		return fmt.Errorf("failed to add the finalizer to Incident %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Added the finalizer before the quarantine of the node", "node", incident.Name)

	return nil
}

// dropFinalizer removes the finalizer of the stage from an Incident whose node no quarantine holds.
func (r *Reconciler) dropFinalizer(ctx context.Context, incident *v1alpha1.Incident) error {
	if !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return nil
	}

	if err := r.store.SetQuarantineFinalizer(ctx, incident, false); err != nil {
		return fmt.Errorf("failed to remove the finalizer from Incident %s: %w", incident.Name, err)
	}

	klog.FromContext(ctx).V(2).Info("Removed the finalizer: no quarantine holds the node", "node", incident.Name)

	return nil
}

// nodeForPass returns the Node from the cache. It reads a Node that the cache does not have yet, such as a new Node,
// from the API server, and then live is true. It returns a nil Node and no error when the Node is gone.
func (r *Reconciler) nodeForPass(ctx context.Context, name string) (node *v1.Node, live bool, err error) {
	node, err = r.nodes.GetNode(ctx, name)
	if err == nil {
		return node, false, nil
	}

	if !apierrors.IsNotFound(err) {
		return nil, false, fmt.Errorf("failed to read node %s from the cache: %w", name, err)
	}

	node, err = r.nodes.GetNodeDirect(ctx, name)
	if apierrors.IsNotFound(err) {
		klog.FromContext(ctx).V(4).Info("No node to quarantine", "node", name)

		return nil, true, nil
	}

	if err != nil {
		return nil, true, fmt.Errorf("failed to read node %s: %w", name, err)
	}

	return node, true, nil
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
			// Only a failure that joins the quarantine adds tests.
			matches = append(matches, match{entry: entry, actions: actions, tests: r.tests.Matched(ctx, entry, node)})
		}
	}

	return matches, nil
}

// applyMatches adds the actions and the tests of the matches to the recorded quarantine, in the order of the Incident.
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

		q.Tests = mergeTests(q.Tests, m.tests)
	}

	if q.NodeUID == "" && (recorded != nil || len(matches) > 0) {
		q.NodeUID = node.UID
	}

	return q, !equality.Semantic.DeepEqual(before, q)
}

// mergeTests adds the tests of a failure to the tests of a quarantine. It keeps each test once, sorts the tests, and
// keeps the first maxTests. A test stays after its failure ends. It ports
// FetchValidationTestsFromQuarantineSession of fault-quarantine.
func mergeTests(kept, added []string) []string {
	tests := slices.Clone(kept)

	for _, test := range added {
		if !slices.Contains(tests, test) {
			tests = append(tests, test)
		}
	}

	slices.Sort(tests)

	if len(tests) > maxTests {
		tests = tests[:maxTests]
	}

	return tests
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

// releaseOrResume ends a pass with no change to a quarantine that holds. A resolved Incident goes to step 3, the
// release. A paused release resumes the quarantine when a failure opens again: the condition Quarantined becomes True
// again. Both wait while a circuit breaker is TRIPPED, as steps 2 and 3 of fault-quarantine do.
func (r *Reconciler) releaseOrResume(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) error {
	if !v1alpha1.QuarantineHolds(incident.Status.Conditions) {
		return nil
	}

	resolved := v1alpha1.IncidentResolved(&incident.Spec)
	resume := !resolved && meta.IsStatusConditionFalse(incident.Status.Conditions, v1alpha1.ConditionQuarantined)

	if !resolved && !resume {
		return nil
	}

	if stop, err := r.breakerStops(ctx); stop {
		return err
	}

	if resolved {
		return r.releaseResolved(ctx, incident, node)
	}

	return r.recordQuarantineCondition(ctx, incident, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
		"A failure of the node is open again: the quarantine holds")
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
