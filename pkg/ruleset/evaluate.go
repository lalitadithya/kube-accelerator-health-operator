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

// Input is what the rules read for one failure: an Incident rule reads Entry, and a Node rule reads Node.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Input
type Input struct {
	// Entry is the failure that an Incident rule reads.
	Entry *v1alpha1.IncidentEntry
	// Node is the Node that a Node rule reads.
	Node *corev1.Node

	// AnyNode makes each Node rule match when Node is nil.
	AnyNode bool

	// TypeOnly makes each Incident rule read only the type of Entry and a set selector, and match when it needs more.
	TypeOnly bool
}

// EvaluationError reports the rule set whose evaluation failed, which could have won.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError
type EvaluationError struct {
	// RuleSet is the name of the rule set.
	RuleSet string
	// Err is the error of the evaluation.
	Err error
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
	// ruleSets holds the compiled rule sets in the order of evaluation.
	ruleSets []compiledRuleSet[T]
}

// compiledRuleSet is a rule set with its compiled rules.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet
type compiledRuleSet[T Entry] struct {
	// entry is the rule set as the caller stores it.
	entry T
	// name is the name of the rule set.
	name string
	// all holds the compiled rules of the all list.
	all []compiledRule
	// any holds the compiled rules of the any list.
	any []compiledRule

	// reading is what the rule set reads of a failure.
	reading celrule.Reading
}

// compiledRule holds one compiled rule of the kind Incident or Node.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule
type compiledRule struct {
	// path names the rule in the errors, such as match.all[1].
	path string
	// incident is the compiled rule of the kind Incident, or nil.
	incident *celrule.IncidentRule
	// node is the compiled rule of the kind Node, or nil.
	node *celrule.NodeRule
}

// Compile compiles the rule sets, and orders them by priority, then by the order of the configuration.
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

	slices.SortStableFunc(evaluator.ruleSets, func(a, b compiledRuleSet[T]) int {
		return cmp.Compare(b.entry.Common().Priority, a.entry.Common().Priority)
	})

	return evaluator, nil
}

// compileRuleSet compiles the match lists of one rule set, and finds what the rule set reads of a failure.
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

// readingOf returns what the rules of a match list read of a failure together, with join And for all and Or for any.
func readingOf(rules []compiledRule, join func(celrule.Reading, celrule.Reading) celrule.Reading) celrule.Reading {
	reading := celrule.ReadsType

	for _, rule := range rules {
		if rule.incident != nil {
			reading = join(reading, rule.incident.Reading())
		}
	}

	return reading
}

// compileRules compiles the rules of the match list named list, and fails at the first rule that does not compile.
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

// First returns the first rule set that keep accepts and that matches one of inputs, with the index of that input.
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

// Matching returns each rule set that keep accepts and that matches input, and each rule set that fails for input.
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

// Reading returns what the rule set named name reads of a failure, or celrule.ReadsAggregate for an unknown name.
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

// matches evaluates the match list of the rule set: all when it has rules, else any.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet.matches
func (r compiledRuleSet[T]) matches(input Input) (bool, error) {
	if len(r.all) > 0 {
		return evaluateAll(r.all, input)
	}

	return evaluateAny(r.any, input)
}

// evaluateAll gives the result of && in CEL: a rule that does not match decides, also when another rule fails.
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

// evaluateAny gives the result of || in CEL: a rule that matches decides, also when another rule fails.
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

// evaluateInput evaluates the rule against the failure or the Node of input.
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
