package evaluator

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// Candidate is an open failure that a remediation can start from.
type Candidate struct {
	// Entry is the open failure.
	Entry *v1alpha1.IncidentEntry
	// Step is the first step of the recovery ladder of an impacted entity.
	Step v1alpha1.RecoveryStep
	// Target is the entity that the step acts on: the node, or a device for a step at the scope of a device.
	Target v1alpha1.EntitySelector
}

// Candidates returns the open failures of incident whose recovery ladder starts with an action, NodeFailed first.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func Candidates(incident *v1alpha1.Incident) []Candidate {
	var candidates []Candidate

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue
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

// NeedsAction reports whether an open failure of incident still starts its recovery ladder with action on target.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.qualifyingFault
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.substituteConfig
func NeedsAction(incident *v1alpha1.Incident, action string, target v1alpha1.EntitySelector) bool {
	return slices.ContainsFunc(Candidates(incident), func(c Candidate) bool {
		return c.Step.Action == action && c.Target == target
	})
}

// firstStep returns the first step of the ladder of impact, if it has an action, and the entity that it acts on.
func firstStep(impact v1alpha1.Impact, node string) (v1alpha1.RecoveryStep, v1alpha1.EntitySelector, bool) {
	nodeTarget := v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: node}

	if len(impact.RecoveryLadder) == 0 {
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false
	}

	step := impact.RecoveryLadder[0]
	if step.Action == "" {
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false
	}

	switch {
	case impact.Selector == nodeTarget:
		return step, nodeTarget, true
	case impact.Selector.Kind == v1alpha1.EntityKindNode:
		return v1alpha1.RecoveryStep{}, v1alpha1.EntitySelector{}, false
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

// Decision is the remediation that the rules decide for a node.
// NVSentinel: data-models/protobufs/health_event.proto: RemediationDecision
type Decision struct {
	// RuleSet is the rule that decided, as policy/rule, or empty when no rule matched.
	RuleSet string
	// Stopped is true when the rule turns the remediation off, or when no rule matched.
	Stopped bool
	// Candidate is the failure that the rule matched, whose first recovery step is the remediation.
	Candidate Candidate
}

// Decide decides the remediation of node from candidates, with the remediation sections of policies.
// NVSentinel: fault-remediation/pkg/reconciler/stop.go: FaultRemediationReconciler.evaluateStop
func Decide(ctx context.Context, policies *pipelinepolicy.Policies, candidates []Candidate,
	node *corev1.Node) (*Decision, error) {
	logger := klog.FromContext(ctx)

	var failures []*v1alpha1.IncidentEntry

	for _, candidate := range candidates {
		if !slices.Contains(failures, candidate.Entry) {
			failures = append(failures, candidate.Entry)
		}
	}

	winner, err := pipelinepolicy.Decide(policies, pipelinepolicy.Remediation, failures, node)
	if err != nil {
		logger.Error(err, "Rule evaluation failed", "node", node.Name)

		return nil, fmt.Errorf("evaluate the rules for node %s: %w", node.Name, err)
	}

	if winner.Section == nil {
		logger.V(2).Info("No rule matched, remediation will not run", "node", node.Name)

		return &Decision{Stopped: true}, nil
	}

	if !winner.Section.Enabled {
		logger.V(2).Info("Stop rule matched, remediation will not run", "node", node.Name, "rule", winner.Name)

		return &Decision{RuleSet: winner.Name, Stopped: true}, nil
	}

	chosen := slices.IndexFunc(candidates, func(c Candidate) bool { return c.Entry == winner.Failure })

	return &Decision{RuleSet: winner.Name, Candidate: candidates[chosen]}, nil
}
