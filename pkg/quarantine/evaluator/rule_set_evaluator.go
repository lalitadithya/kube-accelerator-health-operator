package evaluator

import (
	"context"
	"errors"
	"fmt"

	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// InitializeRuleSetEvaluators compiles the rules of a QuarantinePolicy, one
// rule set for each rule. The name of a rule set is the name of the policy and
// the name of the rule, such as gpu-nodes/fatal-failures.
func InitializeRuleSetEvaluators(policy *v1alpha1.QuarantinePolicy) ([]RuleSetEvaluatorIface, error) {
	var (
		ruleSetEvals []RuleSetEvaluatorIface
		errs         []error
	)

	for _, ruleSet := range policy.Spec.Rules {
		name := RuleSetName(policy, ruleSet)

		if len(ruleSet.Match.Any) > 0 {
			evaluators, err := createEvaluators(ruleSet.Match.Any)
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: %w", ruleSet.Name, err))
			} else {
				eval := NewAnyRuleSetEvaluator(evaluators, name, int(ruleSet.Priority))
				ruleSetEvals = append(ruleSetEvals, eval)

				klog.V(5).InfoS("Initialized ruleSetEvaluator", "ruleSet", name)
			}
		}

		if len(ruleSet.Match.All) > 0 {
			evaluators, err := createEvaluators(ruleSet.Match.All)
			if err != nil {
				errs = append(errs, fmt.Errorf("rule %s: %w", ruleSet.Name, err))
			} else {
				eval := NewAllRuleSetEvaluator(evaluators, name, int(ruleSet.Priority))
				ruleSetEvals = append(ruleSetEvals, eval)

				klog.V(5).InfoS("Initialized ruleSetEvaluator", "ruleSet", name)
			}
		}
	}

	return ruleSetEvals, errors.Join(errs...)
}

// RuleSetName is the name of the rule set of a rule of a QuarantinePolicy.
func RuleSetName(policy *v1alpha1.QuarantinePolicy, rule v1alpha1.QuarantineRule) string {
	return policy.Name + "/" + rule.Name
}

func createEvaluators(rules []v1alpha1.Rule) ([]RuleEvaluator, error) {
	evaluators := []RuleEvaluator{}

	var errs []error

	for _, rule := range rules {
		var eval RuleEvaluator

		var err error

		switch rule.Kind {
		// Add cases for other kinds of evaluators as needed
		case v1alpha1.RuleKindIncident:
			eval, err = newIncidentRule(rule.Expression)

		case v1alpha1.RuleKindNode:
			eval, err = newNodeRule(rule.Expression)

		default:
			err = fmt.Errorf("unknown evaluator kind: %s", rule.Kind)
		}

		if err != nil {
			errs = append(errs, err)
			continue
		}

		evaluators = append(evaluators, eval)
	}

	return evaluators, errors.Join(errs...)
}

type incidentRule struct {
	rule *celrule.IncidentRule
}

func newIncidentRule(expression string) (RuleEvaluator, error) {
	if err := celrule.CheckBooleanExpression(celrule.IncidentVar, expression); err != nil {
		return nil, err
	}

	rule, err := celrule.NewIncidentRule(expression)
	if err != nil {
		return nil, err
	}

	return &incidentRule{rule: rule}, nil
}

func (r *incidentRule) Evaluate(_ context.Context, input Input) (bool, error) {
	return r.rule.Evaluate(input.Entry)
}

// nodeRule evaluates a Node rule against the Node of the Incident.
type nodeRule struct {
	rule *celrule.NodeRule
}

func newNodeRule(expression string) (RuleEvaluator, error) {
	if err := celrule.CheckBooleanExpression(celrule.NodeVar, expression); err != nil {
		return nil, err
	}

	rule, err := celrule.NewNodeRule(expression)
	if err != nil {
		return nil, err
	}

	return &nodeRule{rule: rule}, nil
}

func (r *nodeRule) Evaluate(_ context.Context, input Input) (bool, error) {
	if input.Node == nil {
		return false, errors.New("failed to get node metadata: no node")
	}

	return r.rule.Evaluate(input.Node)
}
