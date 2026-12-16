package evaluator

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// noAction is the action of a recovery step that recovers nothing, the NONE recommended action of NVSentinel.
const noAction = "NONE"

// Candidate is an open failure of the node of an Incident that a remediation can start from, with the first step of
// the recovery ladder of an impacted entity in it, and the entity that the step acts on: the node, or a device of the
// node for a step at the scope of a device. The remediation stage runs only the first step of a ladder yet.
type Candidate struct {
	Entry  *v1alpha1.IncidentEntry
	Step   v1alpha1.RecoveryStep
	Target v1alpha1.EntitySelector
}

// Candidates returns the remediation candidates of incident (step 5 of the pass of fault-remediation in Kubernetes
// mode, "Remediation candidates"): its open failures whose recovery ladder for the node, or for a device of the node,
// starts with an action. A failure whose first step has no action, or the action NONE, is not a candidate, as a fault
// with the recommended action NONE in NVSentinel. The NodeFailed failures come first, so that their ladder wins over
// the ladder of a degraded node or of a device when one rule set matches both.
func Candidates(incident *v1alpha1.Incident) []Candidate {
	var candidates []Candidate

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue // only open failures are remediated
		}

		for _, impact := range entry.Impact {
			if step, target, ok := firstStep(impact, incident.Name); ok {
				candidates = append(candidates, Candidate{Entry: entry, Step: step, Target: target})
			}
		}
	}

	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		return failedFirst(a.Entry.Type) - failedFirst(b.Entry.Type)
	})

	return candidates
}

// InsideDrain returns the candidates whose target the recorded drain moved the pods of: every candidate after a drain
// of the whole node, and only the candidates of a drained device after a partial drain (drainCoversAction of
// fault-remediation). An action outside a partial drain would stop pods that were not drained, such as a reboot of a
// node whose drain moved the pods of one GPU.
func InsideDrain(candidates []Candidate, drain *v1alpha1.DrainStatus) []Candidate {
	if drain == nil || len(drain.Devices) == 0 {
		return candidates
	}

	return slices.DeleteFunc(slices.Clone(candidates), func(c Candidate) bool {
		return !slices.Contains(drain.Devices, c.Target)
	})
}

// NeedsAction reports whether an open failure of the node of incident still starts its recovery ladder with action on
// target. A Pending remediation creates its RemediationRequest only then, as a Pending record of fault-remediation
// needs an open fault with its action (qualifyingFault).
func NeedsAction(incident *v1alpha1.Incident, action string, target v1alpha1.EntitySelector) bool {
	return slices.ContainsFunc(Candidates(incident), func(c Candidate) bool {
		return c.Step.Action == action && c.Target == target
	})
}

// firstStep returns the first step of the recovery ladder of an impact, when it has an action, with the entity that the
// step acts on. The impact on the node is recovered on the node. The impact on a device is recovered on the device for
// a step at the scope of a device, such as a reset, and on the node for a step at the scope of the node, such as a
// reboot.
func firstStep(impact v1alpha1.Impact, node string) (v1alpha1.RecoveryStep, v1alpha1.EntitySelector, bool) {
	nodeTarget := v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}

	if len(impact.RecoveryLadder) == 0 {
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false
	}

	step := impact.RecoveryLadder[0]
	if step.Action == "" || step.Action == noAction {
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false
	}

	switch {
	case impact.Selector == nodeTarget:
		return step, nodeTarget, true
	case impact.Selector.Kind == v1alpha1.EntityKindNode:
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false // another node
	case step.Scope == v1alpha1.ScopeDevice:
		return step, impact.Selector, true
	default:
		return step, nodeTarget, true
	}
}

// failedFirst orders the failures of a node: NodeFailed first.
func failedFirst(t v1alpha1.IncidentType) int {
	if t == v1alpha1.IncidentTypeNodeFailed {
		return 0
	}

	return 1
}

// Decision is the remediation that the rule sets decide for a node.
type Decision struct {
	// RuleSet is the rule set that decided, as policy/rule. It is empty when no rule set matched.
	RuleSet string
	// Stopped is true when the node is not remediated: the rule set stops the remediation, or no rule set matched.
	Stopped bool
	// Candidate is the failure that the rule set matched, whose first recovery step is the remediation.
	Candidate Candidate
}

// Decide decides the remediation of node from its candidates. It evaluates the rule sets for each candidate, with the
// Node, as fault-remediation evaluates its stop rule sets for each fault with the Node (evaluateStop). An Incident rule
// matches when it matches one of the failures, so the rule set that comes first in the order of evaluation and matches
// a candidate decides, and the first candidate that it matches gives the action. A rule set that stops the
// remediation, or no match, stops it. A rule set that cannot be evaluated returns an error, and nothing is decided.
//
// node is the live Node that the pass read before it decides. A Node cache that lags cannot choose the remediation.
func (p *Policies) Decide(ctx context.Context, candidates []Candidate, node *corev1.Node) (*Decision, error) {
	logger := klog.FromContext(ctx)

	var (
		winner remediationRuleSet
		chosen Candidate
		best   = -1
	)

	for _, candidate := range candidates {
		matched, ok, err := p.evaluator.Evaluate(ruleset.Input{Entry: candidate.Entry, Node: node})
		if err != nil {
			logger.Error(err, "Rule set evaluation failed", "node", node.Name, "failure", candidate.Entry.Type)

			return nil, fmt.Errorf("evaluate the rule sets for node %s: %w", node.Name, err)
		}

		if order := p.order[matched.name]; ok && (best < 0 || order < best) {
			winner, chosen, best = matched, candidate, order
		}
	}

	if best < 0 {
		logger.V(2).Info("No rule set matched, remediation will not run", "node", node.Name)

		return &Decision{Stopped: true}, nil
	}

	if winner.stopped() {
		logger.V(2).Info("Stop rule set matched, remediation will not run", "node", node.Name, "ruleSet", winner.name)

		return &Decision{RuleSet: winner.name, Stopped: true}, nil
	}

	return &Decision{RuleSet: winner.name, Candidate: chosen}, nil
}
