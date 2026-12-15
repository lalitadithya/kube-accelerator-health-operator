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
// the recovery ladder of the node in it. The remediation stage runs only the first step of a ladder yet.
type Candidate struct {
	Entry *v1alpha1.IncidentEntry
	Step  v1alpha1.RecoveryStep
}

// Candidates returns the remediation candidates of incident (step 5 of the pass of fault-remediation in Kubernetes
// mode, "Remediation candidates"): its open failures whose recovery ladder for the node starts with an action. A
// failure whose first step has no action, or the action NONE, is not a candidate, as a fault with the recommended
// action NONE in NVSentinel. The NodeFailed failures come first, so that their ladder wins over the ladder of a
// degraded node when one rule set matches both.
func Candidates(incident *v1alpha1.Incident) []Candidate {
	var candidates []Candidate

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue // only open failures are remediated
		}

		if step, ok := firstStep(entry, incident.Name); ok {
			candidates = append(candidates, Candidate{Entry: entry, Step: step})
		}
	}

	slices.SortStableFunc(candidates, func(a, b Candidate) int {
		return failedFirst(a.Entry.Type) - failedFirst(b.Entry.Type)
	})

	return candidates
}

// NeedsAction reports whether an open failure of the node of incident still starts its recovery ladder with action. A
// Pending remediation creates its RemediationRequest only then, as a Pending record of fault-remediation needs an open
// fault with its action (qualifyingFault).
func NeedsAction(incident *v1alpha1.Incident, action string) bool {
	return slices.ContainsFunc(Candidates(incident), func(c Candidate) bool { return c.Step.Action == action })
}

// firstStep returns the first step of the recovery ladder of the impact of entry on the node, when it has an action.
func firstStep(entry *v1alpha1.IncidentEntry, node string) (v1alpha1.RecoveryStep, bool) {
	for _, impact := range entry.Impact {
		if impact.Selector.Kind != v1alpha1.EntityKindNode || impact.Selector.Match != node ||
			len(impact.RecoveryLadder) == 0 {
			continue
		}

		step := impact.RecoveryLadder[0]

		return step, step.Action != "" && step.Action != noAction
	}

	return v1alpha1.RecoveryStep{}, false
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
