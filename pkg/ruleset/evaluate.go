package ruleset

// NVSentinel: commons/pkg/ruleset/evaluate.go

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"

	"github.com/google/cel-go/cel"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// ErrRuleKind means that a rule kind is not Incident, Node or Pod.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleKind
var ErrRuleKind = fmt.Errorf("invalid rule kind: %w", sharederrors.ErrInvalid)

// ErrRuleExpression means that a CEL expression does not compile, or does not return a boolean.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleExpression
var ErrRuleExpression = fmt.Errorf("invalid rule expression: %w", sharederrors.ErrInvalid)

// ErrMissingInput means that a rule needs the entry, the Node or the pod, and the caller did not give it.
// NVSentinel: commons/pkg/ruleset/evaluate.go: ErrMissingInput
var ErrMissingInput = fmt.Errorf("missing rule input: %w", sharederrors.ErrInvalid)

// Evaluator holds the rule sets of a stage, compiled and in the order of evaluation.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator
type Evaluator[T Item] struct {
	// ruleSets holds the compiled rule sets in the order of evaluation.
	ruleSets []compiledRuleSet[T]
}

// Compile compiles the rule sets, and orders them by priority, then by the order of the configuration.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Compile
func Compile[T Item](ruleSets []T) (*Evaluator[T], error) {
	evaluator := &Evaluator[T]{}

	var errs []error

	for _, item := range ruleSets {
		compiled, err := compileRuleSet(item)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		evaluator.ruleSets = append(evaluator.ruleSets, compiled)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	slices.SortStableFunc(evaluator.ruleSets, func(ruleSet, otherRuleSet compiledRuleSet[T]) int {
		return cmp.Compare(otherRuleSet.item.Common().Priority, ruleSet.item.Common().Priority)
	})

	return evaluator, nil
}

// compileRuleSet compiles the match lists of one rule set, and finds what the rule set reads of an entry.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compileRuleSet
func compileRuleSet[T Item](item T) (compiledRuleSet[T], error) {
	common := item.Common()
	compiled := compiledRuleSet[T]{item: item, name: common.Name}

	var nodeOptions []cel.EnvOption
	if common.CriteriaFunctions {
		nodeOptions = celrule.CriteriaOptions()
	}

	var err error

	if compiled.all, err = compileRules("all", common.Match.All, nodeOptions); err != nil {
		return compiled, fmt.Errorf("failed to compile rule set %q: %w", common.Name, err)
	}

	if compiled.any, err = compileRules("any", common.Match.Any, nodeOptions); err != nil {
		return compiled, fmt.Errorf("failed to compile rule set %q: %w", common.Name, err)
	}

	if len(compiled.all) > 0 {
		compiled.reading = allReading(compiled.all)
	} else {
		compiled.reading = anyReading(compiled.any)
	}

	return compiled, nil
}

// allReading returns what the rules of an all list read of an entry together.
func allReading(rules []compiledRule) celrule.Reading {
	reading := celrule.ReadsType

	for _, rule := range rules {
		if rule.incident != nil {
			reading = reading.And(rule.incident.Reading())
		}
	}

	return reading
}

// anyReading returns what the rules of an any list read of an entry together.
func anyReading(rules []compiledRule) celrule.Reading {
	reading := celrule.ReadsType

	for _, rule := range rules {
		if rule.incident != nil {
			reading = reading.Or(rule.incident.Reading())
		}
	}

	return reading
}

// compileRules compiles the rules of the match list named list, the Node rules with nodeOptions, and stops at an error.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compileRules
// NVSentinel: commons/pkg/ruleset/validate.go: validateRule
func compileRules(list string, rules []incidentv1alpha1.Rule, nodeOptions []cel.EnvOption) ([]compiledRule, error) {
	compiledRules := make([]compiledRule, 0, len(rules))

	for i, rule := range rules {
		compiled := compiledRule{path: fmt.Sprintf("match.%s[%d]", list, i)}

		var err error

		switch rule.Kind {
		case incidentv1alpha1.RuleKindIncident:
			err = celrule.CheckBooleanExpression(celrule.IncidentVar, rule.Expression)
			if err == nil {
				compiled.incident, err = celrule.NewIncidentRule(rule.Expression)
			}
		case incidentv1alpha1.RuleKindNode:
			err = celrule.CheckBooleanExpression(celrule.NodeVar, rule.Expression, nodeOptions...)
			if err == nil {
				compiled.node, err = celrule.NewNodeRule(rule.Expression, nodeOptions...)
			}
		case incidentv1alpha1.RuleKindPod:
			compiled.pod, compiled.namespaces, err = compilePodRule(rule)
		default:
			return nil, fmt.Errorf("%s.kind: %w: %q", compiled.path, ErrRuleKind, rule.Kind)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to compile %s.expression: %w: %w", compiled.path, ErrRuleExpression, err)
		}

		compiledRules = append(compiledRules, compiled)
	}

	return compiledRules, nil
}

// compilePodRule compiles the expression of a Pod rule, and the regular expression of its namespace glob, or nil.
func compilePodRule(rule incidentv1alpha1.Rule) (*celrule.PodRule, *regexp.Regexp, error) {
	if err := celrule.CheckBooleanExpression(celrule.PodVar, rule.Expression); err != nil {
		return nil, nil, fmt.Errorf("failed to check the Pod rule: %w", err)
	}

	pod, err := celrule.NewPodRule(rule.Expression)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to compile the Pod rule: %w", err)
	}

	if rule.Namespace == "" {
		return pod, nil, nil
	}

	return pod, regexp.MustCompile("^(?:" + NamespaceRegexp(rule.Namespace) + ")$"), nil
}

// NamespaceRegexp returns the regular expression, with no anchors, of the namespaces that the namespace glob matches.
func NamespaceRegexp(glob string) string {
	var expression strings.Builder

	for _, char := range glob {
		switch char {
		case '*':
			expression.WriteString(".*")
		case '?':
			expression.WriteString(".")
		default:
			expression.WriteString(regexp.QuoteMeta(string(char)))
		}
	}

	return expression.String()
}

// InitStage adds the series of the stage at 0 for each rule set that keep accepts, so that the first count shows.
// NVSentinel: commons/pkg/ruleset/metrics.go: Metrics.Init
func (e *Evaluator[T]) InitStage(stage string, keep func(T) bool) {
	for _, ruleSet := range e.ruleSets {
		if keep(ruleSet.item) {
			matches.WithLabelValues(stage, ruleSet.name)
			evaluationErrors.WithLabelValues(stage, ruleSet.name)
		}
	}
}

// First returns the first rule set that keep accepts and that matches input, and counts the win for the stage.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Evaluate
// NVSentinel: commons/pkg/ruleset/metrics.go: Observe
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateRulesets
func (e *Evaluator[T]) First(
	ctx context.Context,
	stage string,
	input Input,
	keep func(T) bool,
) (winner T, matched bool, err error) {
	var errs []error

	for _, ruleSet := range e.ruleSets {
		if keep != nil && !keep(ruleSet.item) {
			continue
		}

		isMatch, matchErr := ruleSet.matches(ctx, input)
		if matchErr != nil {
			evaluationErrors.WithLabelValues(stage, ruleSet.name).Inc()
			errs = append(errs, &EvaluationError{RuleSet: ruleSet.name, Err: matchErr})

			continue
		}

		if isMatch {
			matches.WithLabelValues(stage, ruleSet.name).Inc()

			return ruleSet.item, true, errors.Join(errs...)
		}
	}

	return winner, false, errors.Join(errs...)
}

// Matching returns each rule set that keep accepts and that matches input, and each rule set that fails for input.
func (e *Evaluator[T]) Matching(
	ctx context.Context,
	stage string,
	input Input,
	keep func(T, celrule.Reading) bool,
) (matched, failed []T, err error) {
	var errs []error

	for _, ruleSet := range e.ruleSets {
		if keep != nil && !keep(ruleSet.item, ruleSet.reading) {
			continue
		}

		isMatch, matchErr := ruleSet.matches(ctx, input)
		if matchErr != nil {
			evaluationErrors.WithLabelValues(stage, ruleSet.name).Inc()
			failed = append(failed, ruleSet.item)
			errs = append(errs, &EvaluationError{RuleSet: ruleSet.name, Err: matchErr})

			continue
		}

		if isMatch {
			matched = append(matched, ruleSet.item)
		}
	}

	return matched, failed, errors.Join(errs...)
}

// Items returns the rule sets in the order of evaluation.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Names
func (e *Evaluator[T]) Items() []T {
	items := make([]T, len(e.ruleSets))

	for i, ruleSet := range e.ruleSets {
		items[i] = ruleSet.item
	}

	return items
}
