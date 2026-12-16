package controller

// This file is the quarantine of the fault-quarantine of NVSentinel: step 2 of the pass of Kubernetes mode
// (nodestore_loop.go), and the decision code that it shares with database mode (reconciler.go). The quarantine
// annotations of the Node are gone: the status of the Incident records the quarantine, and the open failures of the
// Incident are the faults of the session.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/evaluator"
)

type rulesetsConfig struct {
	TaintConfigMap     map[string]*v1.Taint
	LabelConfigMap     map[string]*v1alpha1.QuarantineLabel
	CordonConfigMap    map[string]bool
	RuleSetPriorityMap map[string]int
	RuleSetOrderMap    map[string]int
}

// keyValTaint represents a taint key-value pair used for deduplication and priority tracking
type keyValTaint struct {
	Key   string
	Value string
}

// keyEffectTaint identifies a node taint the way the API server does: a node holds at most one taint per key and
// effect.
type keyEffectTaint struct {
	Key    string
	Effect string
}

type selectedLabel struct {
	Value    string
	Priority int
	Order    int
}

// sessionActionUpdate holds the taints, the cordon and the labels of a quarantine.
// evaluateSessionActions returns what the rule sets of a failure require, and buildSessionActionUpdate narrows it to
// what the quarantine does not have yet.
type sessionActionUpdate struct {
	taints []v1alpha1.AppliedTaint
	cordon bool
	// cordonPreExisting is true when the node is already cordoned. Only buildSessionActionUpdate sets it.
	cordonPreExisting bool
	// appliedLabels holds the rule labels that the rule sets select.
	appliedLabels []v1alpha1.AppliedLabel
	// matched are the names of the rule sets that matched. Only evaluateSessionActions sets it.
	matched []string
}

// match is an open failure that a rule set matches, with the actions of the rule sets that match it, and the tests of
// the rules of the RemediationPolicies that match it.
type match struct {
	entry   *v1alpha1.IncidentEntry
	actions sessionActionUpdate
	tests   []string
}

// maxTests is the most tests of a quarantine, and of a ValidationRequest.
const maxTests = 16

// quarantineIncident runs a pass of Kubernetes mode for one Incident. Step 1 ends the quarantine of a Node that is
// gone, or that someone else uncordoned or untainted. Step 2 evaluates the rule sets for each open failure, and applies
// to the Node what they require that the quarantine does not have yet. As in Kubernetes mode, the Node comes first and the
// record second: the pass ends with one write, which records the quarantine in the status of the Incident with the
// condition Quarantined. A failure that a rule set matches quarantines the node even when the rule sets apply nothing
// to it, as fault-quarantine quarantines a node whose only taint it drops. A failure that no rule set matches records
// Quarantined False with the reason Stopped. Step 3 releases the node of a resolved Incident (see release.go). The
// stage does not delete the Incident after the release: the TTL controller of the router does. A pass that finds no
// work to do writes nothing.
//
// The finalizer of the stage keeps the Incident until its quarantine ends. A pass adds it before the first change of
// the Node, and removes it when no quarantine holds the node. Each is the one write of its pass.
func (r *Reconciler) quarantineIncident(ctx context.Context, incident *v1alpha1.Incident) error {
	logger := klog.FromContext(ctx)
	resolved := v1alpha1.IncidentResolved(&incident.Spec)

	if released(incident) {
		if resolved {
			logger.V(4).Info("The quarantine of the node was released")

			return r.dropFinalizer(ctx, incident)
		}

		// A failure after the release starts the quarantine again, on an Incident that keeps the drain, the
		// remediation and the revalidation of the earlier failures.
		logger.Info("A failure of the node is open after the release of its quarantine", "node", incident.Name)
	}

	if ended(incident) {
		// Someone else ended the quarantine, or its Node is gone. The failures that are open do not quarantine the
		// node again: the quarantine stays ended until the Incident is resolved, as a release. A failure after that
		// quarantines the node again. After the deletion of the Node, the end waits until the remediation stage
		// records the end of its remediation and of its revalidation: the stage deletes their requests when it reads
		// NodeDeleted.
		if resolved && !requestsInFlight(incident) {
			return r.recordQuarantineCondition(ctx, incident, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined,
				"The failures of the node are resolved, after "+v1alpha1.QuarantineEnd(incident.Status.Conditions))
		}

		logger.V(4).Info("The quarantine of the node ended", "reason",
			v1alpha1.ConditionReason(incident.Status.Conditions, v1alpha1.ConditionQuarantined))

		return r.dropFinalizer(ctx, incident)
	}

	node, live, err := r.nodeForPass(ctx, incident.Name)
	if err != nil {
		return err
	}

	// Step 1: the Node of the quarantine is gone, or someone created a new Node with its name. The quarantine ends,
	// with no change to a Node, as the annotations of the quarantine go with the Node in fault-quarantine. The cache
	// can still hold the earlier Node after the stage read the new one, so another UID is checked on the API server.
	if gone := nodeGone(incident, node); gone == "replaced" && !live {
		if node, err = r.nodes.GetNodeDirect(ctx, incident.Name); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to read node %s: %w", incident.Name, err)
		}

		if apierrors.IsNotFound(err) {
			node = nil
		}

		live = true
	}

	if gone := nodeGone(incident, node); gone != "" {
		return r.endForDeletedNode(ctx, incident, gone)
	}

	holds := v1alpha1.QuarantineHolds(incident.Status.Conditions)
	if node == nil || (incident.DeletionTimestamp != nil && !holds) {
		// No Node to quarantine, or a deleted Incident with no quarantine: no quarantine starts.
		return r.dropFinalizer(ctx, incident)
	}

	// Step 1: an uncordon or an untaint by someone else ends the quarantine. The Node comes from nodeForPass, which
	// does not lag a write of this stage.
	lost, err := r.manualChange(ctx, incident, node)
	if err != nil {
		return err
	}

	if lost != "" {
		return r.cancelQuarantine(ctx, incident, lost)
	}

	matches, err := r.matchActions(ctx, incident, node)
	if err != nil {
		return err
	}

	recorded := incident.Status.Quarantine

	q, changed := r.applyMatches(ctx, node, recorded, matches)
	if changed && !live {
		// Every decision outside a Node update uses one snapshot of the Node from the API server, as the plan of a
		// pass does. The rules read the Node from the cache in any case, so the matches stay.
		if node, err = r.nodes.GetNodeDirect(ctx, incident.Name); apierrors.IsNotFound(err) {
			return nil
		} else if err != nil {
			return fmt.Errorf("failed to read node %s: %w", incident.Name, err)
		}

		q, changed = r.applyMatches(ctx, node, recorded, matches)
	}

	if !changed {
		logger.V(4).Info("No quarantine to apply", "matches", len(matches))

		if !holds {
			if controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
				return r.dropFinalizer(ctx, incident)
			}

			return r.recordStopped(ctx, incident)
		}

		return r.releaseOrResume(ctx, incident, node)
	}

	// Step 2 waits while a circuit breaker is tripped. The breakers count a new quarantine, and a quarantine that gets
	// the cordon, before the update of the Node, as fault-quarantine does (startOnNode and joinOnNode).
	if stop, err := r.breakerStops(ctx); stop {
		return err
	}

	// The finalizer comes before the first change of the Node, so that no deleted Incident leaves its quarantine on
	// the Node. The next pass applies the quarantine.
	if !controllerutil.ContainsFinalizer(incident, v1alpha1.QuarantineFinalizer) {
		return r.addFinalizer(ctx, incident)
	}

	if recorded == nil || (q.Cordoned && !recorded.Cordoned) {
		r.recordCordonEvent(node.Name)
	}

	err = r.nodes.UpdateNode(WithNodeUID(ctx, node.UID), node.Name, func(n *v1.Node) error {
		return quarantineNode(ctx, n, q)
	})
	if err != nil {
		return fmt.Errorf("failed to quarantine node %s: %w", node.Name, err)
	}

	condition := quarantinedCondition(incident, quarantineMessage(matches, q))
	if err := r.store.RecordQuarantine(ctx, incident, q, condition); err != nil {
		return fmt.Errorf("failed to record the quarantine of node %s: %w", node.Name, err)
	}

	logger.V(2).Info("Quarantined node", "node", node.Name, "cordoned", q.Cordoned,
		"cordonPreExisting", q.CordonPreExisting, "taints", len(q.Taints), "labels", len(q.Labels),
		"message", condition.Message)

	return nil
}

// recordStopped records Quarantined False with the reason Stopped for an Incident with an open failure that no rule
// set matches, and no quarantine. A later failure that a rule set matches quarantines the node.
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
// from the API server. live reports that read. It returns nil and no error for a Node that is gone.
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
// every action of the failure together.
func (r *Reconciler) matchActions(ctx context.Context, incident *v1alpha1.Incident, node *v1.Node) ([]match, error) {
	var matches []match

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue // only open failures quarantine a node
		}

		actions, err := r.evaluateSessionActions(ctx, evaluator.Input{Entry: entry, Node: node}, r.ruleSetEvals,
			r.rulesets)
		if err != nil && !celrule.IsEvaluationError(err) {
			return nil, fmt.Errorf("failed to evaluate the rule sets for node %s: %w", node.Name, err)
		}

		if len(actions.matched) > 0 {
			// Only a failure that joins the quarantine adds tests, as an event that changes the quarantine
			// annotation adds its tests to the validation annotation in fault-quarantine.
			matches = append(matches, match{entry: entry, actions: actions, tests: r.tests.Matched(ctx, entry, node)})
		}
	}

	return matches, nil
}

// applyMatches adds the actions and the tests of the matching failures to the recorded quarantine, in the order of the
// Incident. On a node with no quarantine, the first failure starts the quarantine, and each other failure joins it. A
// quarantine records the UID of its Node, so a new quarantine differs from no quarantine even when its rule sets apply
// nothing to the node. It returns the quarantine, and whether it differs from the recorded one. node can come from the
// informer cache, so it must not be modified.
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

// mergeTests adds the tests of a failure to the tests of a quarantine, each once and in order, and keeps the first
// maxTests (FetchValidationTestsFromQuarantineSession of fault-quarantine, which computes a unique and sorted list of
// tests across the events of a quarantine session, and keeps the tests of the newest 10 events). A test stays after
// its failure is resolved.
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

// releaseOrResume ends a pass with no quarantine to apply. While the quarantine holds, a resolved Incident goes to step
// 3, the release. A paused release whose Incident has an open failure again resumes the quarantine: the condition
// Quarantined is True again. Both wait while a circuit breaker is tripped, as steps 2 and 3 of fault-quarantine do.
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

// quarantineCondition returns the condition Quarantined of the Incident, with status, reason and message. It keeps the
// time of the last transition of the condition while its status stays.
func quarantineCondition(incident *v1alpha1.Incident, status metav1.ConditionStatus, reason,
	message string) metav1.Condition {
	conditions := slices.Clone(incident.Status.Conditions)

	meta.SetStatusCondition(&conditions, metav1.Condition{
		Type:               v1alpha1.ConditionQuarantined,
		Status:             status,
		ObservedGeneration: incident.Generation,
		Reason:             reason,
		Message:            message,
	})

	return *meta.FindStatusCondition(conditions, v1alpha1.ConditionQuarantined)
}

func (r *Reconciler) evaluateRulesets(
	ctx context.Context,
	input evaluator.Input,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
	taintAppliedMap map[keyValTaint]string,
	appliedLabelsMap *sync.Map,
	selectedLabels map[string]selectedLabel,
	isCordoned *atomic.Bool,
	taintEffectPriorityMap map[keyValTaint]int,
	taintEffectOrderMap map[keyValTaint]int,
	matched *sync.Map,
) error {
	var (
		wg    sync.WaitGroup
		errCh = make(chan error, len(ruleSetEvals))
	)

	for _, eval := range ruleSetEvals {
		wg.Add(1)

		go func(eval evaluator.RuleSetEvaluatorIface) {
			defer wg.Done()

			klog.FromContext(ctx).V(5).Info("Handling failure for ruleset", "ruleset", eval.GetName())

			result, err := eval.Evaluate(ctx, input)
			matchedRuleSet := result == evaluator.RuleEvaluationSuccess

			if matchedRuleSet {
				r.handleSuccessfulRuleEvaluation(
					eval, rulesetsConfig, appliedLabelsMap, selectedLabels,
					isCordoned, taintAppliedMap, taintEffectPriorityMap, taintEffectOrderMap,
				)
				matched.Store(eval.GetName(), true)
			}

			if err != nil {
				r.handleRuleEvaluationError(ctx, input, eval.GetName(), err)

				errCh <- err
			}
		}(eval)
	}

	wg.Wait()
	close(errCh)

	var evaluationErr error
	for err := range errCh {
		evaluationErr = errors.Join(evaluationErr, err)
	}

	return evaluationErr
}

// handleSuccessfulRuleEvaluation processes a successful rule evaluation result
func (r *Reconciler) handleSuccessfulRuleEvaluation(
	eval evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
	appliedLabelsMap *sync.Map,
	selectedLabels map[string]selectedLabel,
	isCordoned *atomic.Bool,
	taintAppliedMap map[keyValTaint]string,
	taintEffectPriorityMap map[keyValTaint]int,
	taintEffectOrderMap map[keyValTaint]int,
) {
	shouldCordon := rulesetsConfig.CordonConfigMap[eval.GetName()]
	if shouldCordon {
		isCordoned.Store(true)
	}

	taintConfig := rulesetsConfig.TaintConfigMap[eval.GetName()]
	if taintConfig != nil {
		r.updateTaintMaps(eval.GetName(), taintConfig, rulesetsConfig, taintAppliedMap, taintEffectPriorityMap,
			taintEffectOrderMap)
	}

	labelConfig := rulesetsConfig.LabelConfigMap[eval.GetName()]
	if labelConfig != nil {
		r.labelUpdateMu.Lock()
		selectRuleLabel(
			selectedLabels,
			*labelConfig,
			rulesetsConfig.RuleSetPriorityMap[eval.GetName()],
			rulesetsConfig.RuleSetOrderMap[eval.GetName()],
		)

		selected := selectedLabels[labelConfig.Key]
		appliedLabelsMap.Store(labelConfig.Key, v1alpha1.AppliedLabel{
			Key:      labelConfig.Key,
			Value:    selected.Value,
			Priority: int32(selected.Priority),
			Order:    int32(selected.Order),
		})
		r.labelUpdateMu.Unlock()
	}
}

func selectRuleLabel(selected map[string]selectedLabel, candidate v1alpha1.QuarantineLabel, priority, order int) {
	current, exists := selected[candidate.Key]
	if exists && (current.Priority > priority || (current.Priority == priority && current.Order > order)) {
		return
	}

	selected[candidate.Key] = selectedLabel{Value: candidate.Value, Priority: priority, Order: order}
}

// updateTaintMaps updates taint maps with priority-based logic to handle multiple rulesets
// affecting the same taint key-value pair. For equal priorities, the later rule set wins, as for labels.
func (r *Reconciler) updateTaintMaps(
	evalName string,
	taintConfig *v1.Taint,
	rulesetsConfig rulesetsConfig,
	taintAppliedMap map[keyValTaint]string,
	taintEffectPriorityMap map[keyValTaint]int,
	taintEffectOrderMap map[keyValTaint]int,
) {
	keyVal := keyValTaint{Key: taintConfig.Key, Value: taintConfig.Value}
	newPriority := rulesetsConfig.RuleSetPriorityMap[evalName]
	newOrder := rulesetsConfig.RuleSetOrderMap[evalName]

	r.taintUpdateMu.Lock()
	defer r.taintUpdateMu.Unlock()

	currentEffect := taintAppliedMap[keyVal]
	currentPriority := taintEffectPriorityMap[keyVal]
	currentOrder := taintEffectOrderMap[keyVal]

	if currentEffect == "" || newPriority > currentPriority ||
		(newPriority == currentPriority && newOrder > currentOrder) {
		taintEffectPriorityMap[keyVal] = newPriority
		taintEffectOrderMap[keyVal] = newOrder
		taintAppliedMap[keyVal] = string(taintConfig.Effect)
	}
}

// handleRuleEvaluationError handles errors during rule evaluation
func (r *Reconciler) handleRuleEvaluationError(
	ctx context.Context,
	input evaluator.Input,
	evalName string,
	err error,
) {
	klog.FromContext(ctx).Error(err, "Rule evaluation failed", "ruleset", evalName, "node", klog.KObj(input.Node),
		"type", input.Entry.Type)
}

// collectTaintsToApply collects all taints that should be applied from the taint map
func (r *Reconciler) collectTaintsToApply(taintAppliedMap map[keyValTaint]string) []v1alpha1.AppliedTaint {
	taintsToBeApplied := make([]v1alpha1.AppliedTaint, 0, len(taintAppliedMap))

	for keyVal, effect := range taintAppliedMap {
		if effect != "" {
			taintsToBeApplied = append(taintsToBeApplied, v1alpha1.AppliedTaint{
				Key:    keyVal.Key,
				Value:  keyVal.Value,
				Effect: v1.TaintEffect(effect),
			})
		}
	}

	return taintsToBeApplied
}

func collectLabelsToApply(labelsMap *sync.Map) []v1alpha1.AppliedLabel {
	labels := []v1alpha1.AppliedLabel{}

	labelsMap.Range(func(_, value any) bool {
		label, ok := value.(v1alpha1.AppliedLabel)

		if ok {
			labels = append(labels, label)
		}

		return true
	})

	return labels
}

// reconcileTaintsWithNode reconciles the taints to apply with the node's current taints and returns the
// set to apply. Both the start of a quarantine and a later failure that joins it use it so they stay in sync:
//   - A taint already on the node with the same key, value and effect is kept and marked PreExisting, so
//     the session-end release leaves it in place.
//   - A taint whose key and effect are already on the node with a different value is dropped with a
//     warning, so applyTaints does not overwrite an operator's own taint and removeTaints does not
//     delete it at unquarantine.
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

// evaluateSessionActions evaluates every rule set against the failure and returns the actions of the ones that match.
func (r *Reconciler) evaluateSessionActions(
	ctx context.Context,
	input evaluator.Input,
	ruleSetEvals []evaluator.RuleSetEvaluatorIface,
	rulesetsConfig rulesetsConfig,
) (sessionActionUpdate, error) {
	taintAppliedMap := make(map[keyValTaint]string)
	taintEffectPriorityMap := make(map[keyValTaint]int)
	taintEffectOrderMap := make(map[keyValTaint]int)

	var (
		appliedLabelsMap sync.Map
		isCordoned       atomic.Bool
		matched          sync.Map
	)

	evaluationErr := r.evaluateRulesets(
		ctx, input, ruleSetEvals, rulesetsConfig,
		taintAppliedMap, &appliedLabelsMap, make(map[string]selectedLabel), &isCordoned,
		taintEffectPriorityMap, taintEffectOrderMap, &matched,
	)

	required := sessionActionUpdate{
		taints:        r.collectTaintsToApply(taintAppliedMap),
		cordon:        isCordoned.Load(),
		appliedLabels: collectLabelsToApply(&appliedLabelsMap),
	}

	matched.Range(func(name, _ any) bool {
		required.matched = append(required.matched, name.(string))

		return true
	})

	slices.Sort(required.matched)

	return required, evaluationErr
}

// buildSessionActionUpdate returns the required actions that the quarantine q does not have yet. node can come from
// the informer cache, so it must not be modified.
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

// sessionTaintsToAdd returns the desired taints whose key and effect the quarantine does not have yet:
//   - If the node already has the same taint, it is returned marked PreExisting, so the session-end release keeps it.
//   - If the node has the same key and effect with a different value, it is skipped, so the other value is not
//     overwritten.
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

	// Reconcile the not-yet-recorded taints with the node the same way the start of a quarantine does.
	return reconcileTaintsWithNode(ctx, node, notRecorded)
}

// addSessionCordon adds a cordon to update when the failure's rule sets require one and the quarantine does not
// cordon the node yet. If the node is already unschedulable, the cordon is marked pre-existing, so the session-end
// release does not uncordon the node.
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

// mergeAppliedTaints merges the taints of a quarantine, as the merge of the applied taints annotation does. It
// returns them in the order of their keys and effects, so that the status of an unchanged quarantine does not change.
func mergeAppliedTaints(existingTaints, incomingTaints []v1alpha1.AppliedTaint) []v1alpha1.AppliedTaint {
	mergedByKey := make(map[taintIdentity]v1alpha1.AppliedTaint, len(existingTaints)+len(incomingTaints))
	for _, taints := range [][]v1alpha1.AppliedTaint{existingTaints, incomingTaints} {
		for _, taint := range taints {
			key := taintIdentity{key: taint.Key, effect: string(taint.Effect)}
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

// mergeAppliedLabels merges the labels of a quarantine, as the merge of the applied labels annotation does: a label
// keeps the value of the rule with the highest priority, and for equal priorities, of the later rule.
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
