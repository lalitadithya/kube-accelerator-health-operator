// Package pipelinepolicy reads the PipelinePolicies for the four stages of the pipeline: the quarantine, the drain, the
// remediation and the revalidation. Each controller calls it in the same way. It calls [Load] once, when it starts. In
// step 2 of a pass, it calls [Decide] with its [Stage], the failures and the Node. It gets the rule that decides the
// stage, with the section of the stage. A controller reads only the section of its own stage.
//
// The rules of all the policies have one order of evaluation: the highest priority first, then the order of the policy
// names and of the rules in each policy. For each stage, the first rule that has the section of the stage and that
// matches one of the failures decides. A rule with no section of the stage lets the next rule decide. The package
// ruleset compiles and evaluates the match of the rules.
package pipelinepolicy

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/celrule"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Stage gives the section of one stage in a rule, or nil when the rule has no section of the stage. A controller
// passes its own Stage to [Decide] and [Rules], and so it gets only the section of its stage.
type Stage[S any] func(rule *v1alpha1.PipelineRule) *S

// The stages of the pipeline. The type parameter of the generic functions is the type of the section. Thus the four
// controllers make the same calls, and each one gets its own section with its type.
var (
	// Quarantine gives the quarantine section of a rule.
	Quarantine Stage[v1alpha1.QuarantineSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.QuarantineSection {
		return rule.Quarantine
	}
	// Drain gives the drain section of a rule.
	Drain Stage[v1alpha1.DrainSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.DrainSection {
		return rule.Drain
	}
	// Remediation gives the remediation section of a rule.
	Remediation Stage[v1alpha1.RemediationSection] = func(rule *v1alpha1.PipelineRule) *v1alpha1.RemediationSection {
		return rule.Remediation
	}
	// Revalidation gives the revalidation section of a rule.
	Revalidation Stage[v1alpha1.RevalidationSection] = func(
		rule *v1alpha1.PipelineRule) *v1alpha1.RevalidationSection {
		return rule.Revalidation
	}
)

// Rule is a rule of the PipelinePolicies, with the section of one stage.
type Rule[S any] struct {
	// Name is the name of the policy and of the rule, such as gpu-nodes/default. The status of an Incident records
	// it.
	Name string
	// Priority is the priority of the rule.
	Priority int32
	// Order is the place of the rule among the rules of all the policies. The policies come in the order of their
	// names, and the rules in their order in each policy. It settles equal priorities.
	Order int32
	// Match is the match of the rule.
	Match v1alpha1.Match
	// Section is the section of the stage in the rule.
	Section *S
}

// Decision is the rule that decides a stage. Its Section is nil when no rule decides.
type Decision[S any] struct {
	Rule[S]

	// Failure is the first failure that the rule matches, in the order of the caller.
	Failure *v1alpha1.IncidentEntry
}

// entry is a rule of the PipelinePolicies as the package ruleset compiles it.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: RemediationRuleSet
type entry struct {
	name   string
	policy string
	order  int32
	rule   *v1alpha1.PipelineRule
}

// Common returns the fields that every rule set has.
// NVSentinel: commons/pkg/ruleset/ruleset.go: RuleSet.Common
func (e entry) Common() ruleset.RuleSet {
	return ruleset.RuleSet{Name: e.name, Priority: int(e.rule.Priority), Match: e.rule.Match}
}

// Policies holds the rules and the circuit breakers of the PipelinePolicies. A controller reads them once, when it
// starts, as the controllers of NVSentinel read their configuration. A change of a policy takes effect at the next
// start of the controller.
type Policies struct {
	items     []v1alpha1.PipelinePolicy
	evaluator *ruleset.Evaluator[entry]
	// place is the place of each rule in the order of evaluation.
	place map[string]int
}

// Load reads the PipelinePolicies from the API server with reader, and compiles the match of each rule. The rules come
// in the order of the policy names, then in their order in the policy: this order breaks the ties of the priorities.
// Load fails when a rule does not compile, so a controller does not start with a policy that it cannot apply. It
// compiles the rules of all the stages, so a policy that does not compile stops each controller.
// NVSentinel: fault-remediation/pkg/config/rule_sets.go: Load
func Load(ctx context.Context, reader client.Reader) (*Policies, error) {
	list := &v1alpha1.PipelinePolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the PipelinePolicies: %w", err)
	}

	ruleset.SortByName(list.Items)

	var (
		entries []entry
		order   int32
	)

	for i := range list.Items {
		policy := &list.Items[i]

		for j := range policy.Spec.Rules {
			entries = append(entries, entry{
				name:   v1alpha1.RuleSetName(policy.Name, policy.Spec.Rules[j].Name),
				policy: policy.Name,
				order:  order,
				rule:   &policy.Spec.Rules[j],
			})
			order++
		}
	}

	evaluator, err := ruleset.Compile(entries)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the PipelinePolicies: %w", err)
	}

	place := map[string]int{}
	for i, name := range evaluator.Names() {
		place[name] = i
	}

	if len(entries) == 0 {
		klog.FromContext(ctx).Info("No rule in the PipelinePolicies: the stages act on no node")
	} else {
		klog.FromContext(ctx).Info("Read the PipelinePolicies", "rules", evaluator.Names())
	}

	return &Policies{items: list.Items, evaluator: evaluator, place: place}, nil
}

// Items returns the PipelinePolicies, in the order of their names. Only the quarantine stage reads them, for their
// circuit breakers.
func (p *Policies) Items() []v1alpha1.PipelinePolicy {
	return p.items
}

// Precedes reports whether the rule named a comes before the rule named b in the order of evaluation. A rule that the
// policies do not have comes after every rule.
func (p *Policies) Precedes(a, b string) bool {
	placeA, okA := p.place[a]
	placeB, okB := p.place[b]

	return okA && (!okB || placeA < placeB)
}

// Decide returns the rule that decides stage for failures on node: the first rule, in the order of evaluation, that
// has the section of the stage and that matches one of failures. An Incident rule reads one failure, and a Node rule
// reads node. With no such rule, the decision has no section. The section can turn the stage off: each stage reads its
// own `enabled` field.
//
// A rule that fails to evaluate for a failure does not match it, and Decide goes on. The error then names each rule
// that failed before the decision: such a rule could have won. A stage that must not act on a doubtful decision returns
// the error, and the pass runs again.
func Decide[S any](p *Policies, stage Stage[S], failures []*v1alpha1.IncidentEntry,
	node *corev1.Node) (Decision[S], error) {
	inputs := make([]ruleset.Input, len(failures))
	for i, failure := range failures {
		inputs[i] = ruleset.Input{Entry: failure, Node: node}
	}

	winner, index, matched, err := p.evaluator.First(inputs, func(e entry) bool { return stage(e.rule) != nil })
	if !matched {
		return Decision[S]{}, err
	}

	return Decision[S]{Rule: ruleOf(winner, stage), Failure: failures[index]}, err
}

// Rules returns the rules that have the section of stage, in the order of evaluation. A controller reads them when it
// starts, for example to compile its section.
func Rules[S any](p *Policies, stage Stage[S]) []Rule[S] {
	var rules []Rule[S]

	for _, e := range p.evaluator.Entries() {
		if stage(e.rule) != nil {
			rules = append(rules, ruleOf(e, stage))
		}
	}

	return rules
}

// ruleOf returns the rule of e with the section of stage.
func ruleOf[S any](e entry, stage Stage[S]) Rule[S] {
	return Rule[S]{Name: e.name, Priority: e.rule.Priority, Order: e.order, Match: e.rule.Match, Section: stage(e.rule)}
}

// MatchingPolicies returns the names of the policies, in the order of their names, that have a rule that can select
// the failure: a rule of any stage whose Incident conditions match it. The caller has no Node, so each Node condition
// counts as a match: the incident service reads no Node. A rule that fails to evaluate for the failure is not a match:
// err then joins an [*ruleset.EvaluationError] for each such rule, with the name of the rule. The incident service
// reads it before it writes a failure, and writes nothing on an error.
func MatchingPolicies(p *Policies, failure *v1alpha1.IncidentEntry) ([]string, error) {
	matched, _, err := p.evaluator.Matching(ruleset.Input{Entry: failure, AnyNode: true}, nil)

	return policyNames(matched), err
}

// AggregatePolicies returns the names of the policies, in their order, with a rule that can need more than one
// incident of a failure. Such a rule (celrule.ReadsAggregate) can count the impacts. The rule must also match an open
// failure of the type when it reads only the type and the status. Each Node condition counts as a match. A rule that
// fails to evaluate is not a match, and err tells of it. The incident service keeps each incident of such a type: a
// drop could stop a later match of the rule.
func AggregatePolicies(p *Policies, incidentType v1alpha1.IncidentType) ([]string, error) {
	input := ruleset.Input{Entry: &v1alpha1.IncidentEntry{Type: incidentType, Status: metav1.ConditionTrue},
		AnyNode: true, TypeOnly: true}
	aggregate := func(e entry) bool { return p.evaluator.Reading(e.name) == celrule.ReadsAggregate }

	matched, _, err := p.evaluator.Matching(input, aggregate)

	return policyNames(matched), err
}

// policyNames returns the names of the policies of the rules, once each, in the order of the names.
func policyNames(entries []entry) []string {
	var policies []string

	for _, e := range entries {
		if !slices.Contains(policies, e.policy) {
			policies = append(policies, e.policy)
		}
	}

	slices.Sort(policies)

	return policies
}

// OpenFailures returns the open failures of incident: its entries with the status True, in the order of the Incident.
// The rules of the quarantine, the drain and the revalidation read them.
func OpenFailures(incident *v1alpha1.Incident) []*v1alpha1.IncidentEntry {
	var failures []*v1alpha1.IncidentEntry

	for i := range incident.Spec.Incidents {
		if incident.Spec.Incidents[i].Status == metav1.ConditionTrue {
			failures = append(failures, &incident.Spec.Incidents[i])
		}
	}

	return failures
}

// AllFailures returns each failure of incident, open or resolved, in the order of the Incident. A resolved failure
// keeps the impact of its last failure. After the resolution, the rules of the stages read them: the rule that decides
// for the resolved failures tells whether a stage is on (see the reason Skipped), and decides the validation.
func AllFailures(incident *v1alpha1.Incident) []*v1alpha1.IncidentEntry {
	failures := make([]*v1alpha1.IncidentEntry, 0, len(incident.Spec.Incidents))

	for i := range incident.Spec.Incidents {
		failures = append(failures, &incident.Spec.Incidents[i])
	}

	return failures
}
