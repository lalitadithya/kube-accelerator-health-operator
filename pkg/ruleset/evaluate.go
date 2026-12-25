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
	corev1 "k8s.io/api/core/v1"
	resourcev1 "k8s.io/api/resource/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
)

// ErrRuleKind means that a rule kind is not Incident, Node or Pod.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleKind
var ErrRuleKind = errors.New("invalid rule kind")

// ErrRuleExpression means that a CEL expression does not compile, or does not return a boolean.
// NVSentinel: commons/pkg/ruleset/validate.go: ErrRuleExpression
var ErrRuleExpression = errors.New("invalid rule expression")

// ErrMissingInput means that a rule needs the entry, the Node or the pod, and the caller did not give it.
// NVSentinel: commons/pkg/ruleset/evaluate.go: ErrMissingInput
var ErrMissingInput = errors.New("missing rule input")

// Input is what the rules read: an Incident rule reads Entry, a Node rule reads Node, and a Pod rule reads Pod.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Input
type Input struct {
	// Entry is the entry of an Incident that an Incident rule reads.
	Entry *incidentv1alpha1.IncidentEntry
	// Node is the Node that a Node rule reads.
	Node *corev1.Node
	// ResourceSlices are the ResourceSlices of Node, which a Node rule with the functions of the criteria reads.
	ResourceSlices []resourcev1.ResourceSlice
	// Pod is the pod that a Pod rule reads.
	Pod *corev1.Pod

	// AnyNode makes each Node rule match when Node is nil.
	AnyNode bool

	// AnyEntry makes each Incident rule match when Entry is nil.
	AnyEntry bool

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
	return fmt.Sprintf("failed to evaluate rule set %q: %v", e.RuleSet, e.Err)
}

// Unwrap returns Err, for errors.Is and errors.As.
// NVSentinel: commons/pkg/ruleset/evaluate.go: EvaluationError.Unwrap
func (e *EvaluationError) Unwrap() error { return e.Err }

// Evaluator holds the rule sets of a stage, compiled and in the order of evaluation.
// NVSentinel: commons/pkg/ruleset/evaluate.go: Evaluator
type Evaluator[T Item] struct {
	// ruleSets holds the compiled rule sets in the order of evaluation.
	ruleSets []compiledRuleSet[T]
}

// compiledRuleSet is a rule set with its compiled rules.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet
type compiledRuleSet[T Item] struct {
	// item is the rule set as the caller stores it.
	item T
	// name is the name of the rule set.
	name string
	// all holds the compiled rules of the all list.
	all []compiledRule
	// any holds the compiled rules of the any list.
	any []compiledRule

	// reading is what the rule set reads of an entry.
	reading celrule.Reading
}

// compiledRule holds one compiled rule of the kind Incident, Node or Pod.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule
type compiledRule struct {
	// path names the rule in the errors, such as match.all[1].
	path string
	// incident is the compiled rule of the kind Incident, or nil.
	incident *celrule.IncidentRule
	// node is the compiled rule of the kind Node, or nil.
	node *celrule.NodeRule
	// pod is the compiled rule of the kind Pod, or nil.
	pod *celrule.PodRule
	// namespaces matches the namespaces of the namespace glob of a Pod rule, or is nil for each namespace.
	namespaces *regexp.Regexp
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

		switch {
		case matchErr != nil:
			evaluationErrors.WithLabelValues(stage, ruleSet.name).Inc()
			failed = append(failed, ruleSet.item)
			errs = append(errs, &EvaluationError{RuleSet: ruleSet.name, Err: matchErr})
		case isMatch:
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

// matches gives the result of && in CEL for the all list when it has rules, else of || for the any list.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRuleSet.matches
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAll
// NVSentinel: commons/pkg/ruleset/evaluate.go: evaluateAny
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluate
func (r compiledRuleSet[T]) matches(ctx context.Context, input Input) (bool, error) {
	rules, all := r.all, true
	if len(rules) == 0 {
		rules, all = r.any, false
	}

	var firstErr error

	for _, rule := range rules {
		isMatch, err := rule.evaluate(ctx, input)
		if err != nil {
			firstErr = cmp.Or(firstErr, fmt.Errorf("failed to evaluate %s: %w", rule.path, err))

			continue
		}

		if isMatch != all {
			return isMatch, nil
		}
	}

	if firstErr != nil {
		return false, firstErr
	}

	return all, nil
}

// evaluate evaluates the rule against the entry, the Node or the pod of input.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluateInput
func (r compiledRule) evaluate(ctx context.Context, input Input) (bool, error) {
	if r.pod != nil {
		if input.Pod == nil {
			return false, fmt.Errorf("%w: a %s rule needs the pod", ErrMissingInput, incidentv1alpha1.RuleKindPod)
		}

		if r.namespaces != nil && !r.namespaces.MatchString(input.Pod.Namespace) {
			return false, nil
		}

		return r.pod.Evaluate(ctx, input.Pod)
	}

	if r.incident != nil {
		return r.evaluateIncident(ctx, input)
	}

	if input.Node == nil {
		if input.AnyNode {
			return true, nil
		}

		return false, fmt.Errorf("%w: a %s rule needs the Node", ErrMissingInput, incidentv1alpha1.RuleKindNode)
	}

	return r.node.Evaluate(ctx, input.Node, input.ResourceSlices)
}

// evaluateIncident evaluates the Incident rule against the entry of input, or matches with AnyEntry and no entry.
// NVSentinel: commons/pkg/ruleset/evaluate.go: compiledRule.evaluateInput
func (r compiledRule) evaluateIncident(ctx context.Context, input Input) (bool, error) {
	if input.Entry == nil {
		if input.AnyEntry {
			return true, nil
		}

		return false, fmt.Errorf("%w: an %s rule needs the entry", ErrMissingInput, incidentv1alpha1.RuleKindIncident)
	}

	if input.TypeOnly {
		return r.incident.EvaluateType(ctx, input.Entry)
	}

	return r.incident.Evaluate(ctx, input.Entry)
}
