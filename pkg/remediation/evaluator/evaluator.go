// Package evaluator decides the remediation of a node with the remediation sections of the PipelinePolicies, in place
// of the stop rule sets of fault-remediation. It reads only the remediation sections of the rules.
package evaluator

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// noAction is the action of a recovery step that recovers nothing, the NONE recommended action of NVSentinel.
const noAction = "NONE"

// Candidate is an open failure that a remediation can start from. Step is the first step of the recovery ladder of an
// impacted entity, and Target is the entity that the step acts on: the node, or a device for a step at the scope of a
// device. The stage runs only the first step of a ladder yet.
type Candidate struct {
	Entry  *v1alpha1.IncidentEntry
	Step   v1alpha1.RecoveryStep
	Target v1alpha1.EntitySelector
}

// Candidates returns the candidates of incident: the open failures whose recovery ladder, on the node or on a device of
// the node, starts with an action. A first step with no action, or with NONE, gives no candidate. The NodeFailed
// failures come first, so their ladder wins when one rule matches several failures.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.candidate
func Candidates(incident *v1alpha1.Incident) []Candidate {
	var candidates []Candidate

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status != metav1.ConditionTrue {
			continue // the stage remediates only open failures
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

// InsideDrain returns the candidates whose target the drain moved the pods of: every candidate after a drain of the
// whole node, else the candidates of a drained device. An action outside a partial drain stops pods that the drain did
// not move, such as a reboot after the drain of one GPU.
// NVSentinel: fault-remediation/pkg/reconciler/drain_scope.go: drainCoversAction
func InsideDrain(candidates []Candidate, drain *v1alpha1.DrainStatus) []Candidate {
	if drain == nil || len(drain.Devices) == 0 {
		return candidates
	}

	return slices.DeleteFunc(slices.Clone(candidates), func(c Candidate) bool {
		return !slices.Contains(drain.Devices, c.Target)
	})
}

// NeedsAction reports whether an open failure of incident still starts its recovery ladder with action on target. A
// Pending remediation creates its RemediationRequest only then. It checks only the action and the target.
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.qualifyingFault
// NVSentinel: fault-remediation/pkg/reconciler/nodestore_loop.go: FaultRemediationReconciler.substituteConfig
func NeedsAction(incident *v1alpha1.Incident, action string, target v1alpha1.EntitySelector) bool {
	return slices.ContainsFunc(Candidates(incident), func(c Candidate) bool {
		return c.Step.Action == action && c.Target == target
	})
}

// firstStep returns the first step of the recovery ladder of impact, when the step has an action, and the entity that
// the step acts on. An impact on the node gives the node. An impact on a device gives the device for a step at the
// scope of a device, such as a reset, else the node. An impact on another node gives nothing.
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

// Decision is the remediation that the rules decide for a node.
// NVSentinel: data-models/protobufs/health_event.proto: RemediationDecision
type Decision struct {
	// RuleSet is the rule that decided, as policy/rule. It is empty when no rule matched.
	RuleSet string
	// Stopped is true when the stage does not remediate the node: the rule turns the remediation off, or no rule
	// matched.
	Stopped bool
	// Candidate is the failure that the rule matched, whose first recovery step is the remediation.
	Candidate Candidate
}

// Decide decides the remediation of node from candidates, with the remediation sections of policies. The rules read
// the failure of each candidate with the Node, and fault-remediation evaluates them for each fault. The rule with the
// highest priority that matches the failure of a candidate, and that has a remediation section, decides. The first
// candidate whose failure it matches gives the action. A section with `enabled: false`, or no match, stops the
// remediation. When a rule fails to evaluate, it could have won: Decide returns an error and no decision.
//
// node must be the live Node that the pass read, so that a cache that lags cannot choose the remediation.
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
