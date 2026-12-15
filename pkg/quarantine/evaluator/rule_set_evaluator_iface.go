// Package evaluator evaluates the rules of the QuarantinePolicies. It is the
// evaluator of the fault-quarantine of NVSentinel, which reads one open failure
// of an Incident and its Node in place of a HealthEvent.
package evaluator

import (
	"context"

	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// Input is what the rules of one evaluation read: one open failure of an
// Incident, and the Node of the Incident.
type Input struct {
	Entry *v1alpha1.IncidentEntry
	Node  *corev1.Node
}

// RuleEvaluationResult represents the result of a rule evaluation
type RuleEvaluationResult int

const (
	RuleEvaluationSuccess RuleEvaluationResult = iota
	RuleEvaluationFailed
)

// RuleEvaluator evaluates a compiled rule from pkg/celrule.
type RuleEvaluator interface {
	Evaluate(context.Context, Input) (bool, error)
}

// evaluateRule converts a celrule result.
func evaluateRule(
	ctx context.Context,
	evaluator RuleEvaluator,
	input Input,
) (RuleEvaluationResult, error) {
	matched, err := evaluator.Evaluate(ctx, input)
	if matched {
		return RuleEvaluationSuccess, err
	}

	return RuleEvaluationFailed, err
}

// Interfaces and base structs
type RuleSetEvaluatorIface interface {
	Evaluate(context.Context, Input) (RuleEvaluationResult, error)
	GetName() string
}

type baseRuleSetEvaluator struct {
	Name     string
	Priority int
}

func (baseEval *baseRuleSetEvaluator) GetName() string {
	return baseEval.Name
}
