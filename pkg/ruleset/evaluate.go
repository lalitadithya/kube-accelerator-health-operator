package ruleset

// NVSentinel: commons/pkg/ruleset/evaluate.go

import (
	"cmp"
	"errors"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// ErrRuleKind means that a rule kind is not Incident or Node.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleKind
var ErrRuleKind = errors.New("invalid rule kind")

// ErrRuleExpression means that a CEL expression does not compile, or does not return a boolean.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleExpression
var ErrRuleExpression = errors.New("invalid rule expression")

// ErrMissingInput means that a rule needs the failure or the Node, and the caller did not give it.
// NVSentinel: commons/pkg/ruleset/evaluate.go: ErrMissingInput
var ErrMissingInput = errors.New("missing rule input")

// Input is what the rules read for one failure. An Incident rule reads Entry, one open failure
// of the Incident, and a Node rule reads Node. The caller gets the Node, for example the drain
// stage from its informer. A caller that has no Node waits before it evaluates, so no rule set
// error comes from a Node that is not there.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Input
type Input struct {
	Entry *v1alpha1.IncidentEntry
	Node  *corev1.Node

	// AnyNode makes each Node rule match when Node is nil. A caller with no Node then finds the rule sets that some
	// Node could match, such as the incident service before it writes a failure.
	AnyNode bool

	// TypeOnly makes each Incident rule read only the type and the status of Entry (see
	// [celrule.IncidentRule.EvaluateType]). A rule that needs the impacts or the message then matches, because a
	// failure of the type can match it.
	TypeOnly bool
}

// EvaluationError reports the rule set whose evaluation failed. The rule set could have won, so a
// stage that must not act on a doubtful decision stops the decision.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError
type EvaluationError struct {
	RuleSet string
	Err     error
}

// Error returns the message of Err, with the name of the rule set.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError.Error
func (e *EvaluationError) Error() string {
	return fmt.Sprintf("rule set %q: %v", e.RuleSet, e.Err)
}

// Unwrap returns Err, for errors.Is and errors.As.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError.Unwrap
func (e *EvaluationError) Unwrap() error { return e.Err }

// Evaluator holds the rule sets of a stage, compiled and in the order of evaluation.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator
type Evaluator[T Entry] struct {
	ruleSets []compiledRuleSet[T]
}

// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet
type compiledRuleSet[T Entry] struct {
	entry T
	name  string
	all   []compiledRule
	any   []compiledRule

	// reading is what the rule set reads of a failure.
	reading celrule.Reading
}

// compiledRule holds one of the two rule kinds. path names the rule in errors, such as
// match.all[1].
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule
type compiledRule struct {
	path     string
	incident *celrule.IncidentRule
	node     *celrule.NodeRule
}

// Compile compiles the rule sets and orders them for First: the highest priority first, and
// the sequence of the configuration for equal priorities. Compile reports each rule that does
// not compile or does not return a boolean.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Compile
func Compile[T Entry](ruleSets []T) (*Evaluator[T], error) {
	evaluator := &Evaluator[T]{}

	var errs []error

	for _, entry := range ruleSets {
		common := entry.Common()

		compiled, err := compileRuleSet(entry, common)
		if err != nil {
			errs = append(errs, err)
			continue
		}

		evaluator.ruleSets = append(evaluator.ruleSets, compiled)
		evaluationErrors.WithLabelValues(compiled.name)
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}

	// A stable sort keeps the sequence of the configuration for equal priorities.
	slices.SortStableFunc(evaluator.ruleSets, func(a, b compiledRuleSet[T]) int {
		return cmp.Compare(b.entry.Common().Priority, a.entry.Common().Priority)
	})

	return evaluator, nil
}

// NVSentinel: commons/pkg/ruleset/evaluate.go: compileRuleSet
func compileRuleSet[T Entry](entry T, common RuleSet) (compiledRuleSet[T], error) {
	compiled := compiledRuleSet[T]{entry: entry, name: common.Name}

	var err error

	if compiled.all, err = compileRules("all", common.Match.All); err != nil {
		return compiled, fmt.Errorf("rule set %q: %w", common.Name, err)
	}

	if compiled.any, err = compileRules("any", common.Match.Any); err != nil {
		return compiled, fmt.Errorf("rule set %q: %w", common.Name, err)
	}

	if len(compiled.all) > 0 {
		compiled.reading = readingOf(compiled.all, celrule.Reading.And)
	} else {
		compiled.reading = readingOf(compiled.any, celrule.Reading.Or)
	}

	return compiled, nil
}

// readingOf returns what the rules of a match list read of a failure together, with join: And for all, Or for any. A
// Node rule reads no failure.
func readingOf(rules []compiledRule, join func(celrule.Reading, celrule.Reading) celrule.Reading) celrule.Reading {
	reading := celrule.ReadsType

	for _, rule := range rules {
		if rule.incident != nil {
			reading = join(reading, rule.incident.Reading())
		}
	}

	return reading
}

// NVSentinel: commons/pkg/ruleset/evaluate.go: compileRules
// NVSentinel: commons/pkg/ruleset/validate.go: validateRule
func compileRules(list string, rules []v1alpha1.Rule) ([]compiledRule, error) {
	compiled := make([]compiledRule, 0, len(rules))

	for i, rule := range rules {
		out := compiledRule{path: fmt.Sprintf("match.%s[%d]", list, i)}

		var err error

		switch rule.Kind {
		case v1alpha1.RuleKindIncident:
			if err = celrule.CheckBooleanExpression(celrule.IncidentVar, rule.Expression); err == nil {
				out.incident, err = celrule.NewIncidentRule(rule.Expression)
			}
		case v1alpha1.RuleKindNode:
			if err = celrule.CheckBooleanExpression(celrule.NodeVar, rule.Expression); err == nil {
				out.node, err = celrule.NewNodeRule(rule.Expression)
			}
		case v1alpha1.RuleKindPod:
			// Only the LifecyclePolicies have Pod rules, and no controller reads them yet. A loader of the
			// LifecyclePolicies adds a Pod rule of package celrule here.
			fallthrough
		default:
			return nil, fmt.Errorf("%s.kind: %w: %q", out.path, ErrRuleKind, rule.Kind)
		}

		if err != nil {
			return nil, fmt.Errorf("%s.expression: %w: %w", out.path, ErrRuleExpression, err)
		}

		compiled = append(compiled, out)
	}

	return compiled, nil
}

// Names returns the rule set names in evaluation order.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Names
func (e *Evaluator[T]) Names() []string {
	names := make([]string, len(e.ruleSets))

	for i, ruleSet := range e.ruleSets {
		names[i] = ruleSet.name
	}

	return names
}

// First returns the first rule set, in the order of Compile, that keep accepts and that matches one of inputs. index is
// the place in inputs of the first input that the winner matches. A nil keep accepts every rule set. matched is false
// when no rule set matches. First does not evaluate the rule sets after the winner.
//
// A rule set that fails for an input does not match that input, and First goes on. err then joins an
// [*EvaluationError] for each rule set that failed before the winner. Such a rule set could have won. A caller that
// must not act on a doubtful decision does not use the winner when err is not nil, and tries again.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Evaluate
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.evaluateRulesets
func (e *Evaluator[T]) First(inputs []Input, keep func(T) bool) (winner T, index int, matched bool, err error) {
	var errs []error

	for _, ruleSet := range e.ruleSets {
		if keep != nil && !keep(ruleSet.entry) {
			continue
		}

		for i, input := range inputs {
			isMatch, matchErr := ruleSet.matches(input)
			if matchErr != nil {
				evaluationErrors.WithLabelValues(ruleSet.name).Inc()
				errs = append(errs, &EvaluationError{RuleSet: ruleSet.name, Err: matchErr})

				continue
			}

			if isMatch {
				return ruleSet.entry, i, true, errors.Join(errs...)
			}
		}
	}

	return winner, 0, false, errors.Join(errs...)
}

// Matching returns each rule set, in the order of Compile, that keep accepts and that matches the input. A nil keep
// accepts every rule set. A rule set that fails to evaluate for the input is in failed, and err joins an
// [*EvaluationError] for it.
func (e *Evaluator[T]) Matching(input Input, keep func(T) bool) (matched, failed []T, err error) {
	var errs []error

	for _, ruleSet := range e.ruleSets {
		if keep != nil && !keep(ruleSet.entry) {
			continue
		}

		isMatch, matchErr := ruleSet.matches(input)

		switch {
		case matchErr != nil:
			evaluationErrors.WithLabelValues(ruleSet.name).Inc()
			failed = append(failed, ruleSet.entry)
			errs = append(errs, &EvaluationError{RuleSet: ruleSet.name, Err: matchErr})
		case isMatch:
			matched = append(matched, ruleSet.entry)
		}
	}

	return matched, failed, errors.Join(errs...)
}

// Reading returns what the rule set with the name reads of a failure: what its rules read together. An unknown name
// gives celrule.ReadsAggregate.
func (e *Evaluator[T]) Reading(name string) celrule.Reading {
	for _, ruleSet := range e.ruleSets {
		if ruleSet.name == name {
			return ruleSet.reading
		}
	}

	return celrule.ReadsAggregate
}

// Entries returns the rule sets in the order of evaluation.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator.Names
func (e *Evaluator[T]) Entries() []T {
	entries := make([]T, len(e.ruleSets))

	for i, ruleSet := range e.ruleSets {
		entries[i] = ruleSet.entry
	}

	return entries
}

// matches evaluates the match list of the rule set. The API allows only one of all and any,
// with at least one rule in it.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet.matches
func (r compiledRuleSet[T]) matches(input Input) (bool, error) {
	if len(r.all) > 0 {
		return evaluateAll(r.all, input)
	}

	return evaluateAny(r.any, input)
}

// evaluateAll gives the result of && in CEL, so the order of the rules does not change it.
// A rule that does not match decides the result, also when another rule fails.
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAll
func evaluateAll(rules []compiledRule, input Input) (bool, error) {
	var firstErr error

	for _, rule := range rules {
		isMatch, err := rule.evaluate(input)
		if err != nil {
			firstErr = cmp.Or(firstErr, err)
			continue
		}

		if !isMatch {
			return false, nil
		}
	}

	if firstErr != nil {
		return false, firstErr
	}

	return true, nil
}

// evaluateAny gives the result of || in CEL, so the order of the rules does not change it.
// A rule that matches decides the result, also when another rule fails.
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAny
func evaluateAny(rules []compiledRule, input Input) (bool, error) {
	var firstErr error

	for _, rule := range rules {
		isMatch, err := rule.evaluate(input)
		if err != nil {
			firstErr = cmp.Or(firstErr, err)
			continue
		}

		if isMatch {
			return true, nil
		}
	}

	return false, firstErr
}

// evaluate names the rule in the error, so the error shows which rule of the rule set failed.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluate
func (r compiledRule) evaluate(input Input) (bool, error) {
	isMatch, err := r.evaluateInput(input)
	if err != nil {
		return false, fmt.Errorf("%s: %w", r.path, err)
	}

	return isMatch, nil
}

// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluateInput
func (r compiledRule) evaluateInput(input Input) (bool, error) {
	if r.incident != nil {
		if input.Entry == nil {
			return false, fmt.Errorf("%w: an %s rule needs the failure", ErrMissingInput, v1alpha1.RuleKindIncident)
		}

		if input.TypeOnly {
			return r.incident.EvaluateType(input.Entry)
		}

		return r.incident.Evaluate(input.Entry)
	}

	if input.Node == nil {
		if input.AnyNode {
			return true, nil
		}

		return false, fmt.Errorf("%w: a %s rule needs the Node", ErrMissingInput, v1alpha1.RuleKindNode)
	}

	return r.node.Evaluate(input.Node)
}
