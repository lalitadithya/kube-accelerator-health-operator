package cache

import (
	"slices"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecyclepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/readiness"
)

// NodeKeys returns the Node keys of the Node rules and of the breakers, the quarantine label keys, and the state label.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeFieldsWithRules
func NodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	keys := nodecache.NewPruningKeys()

	// needed by incident: the state label that it sets on the Node
	keys.AddLabel(incidentv1alpha1.NodeStateLabel)

	for _, policy := range policies.Items() {
		for _, rule := range policy.Spec.Rules {
			addRuleKeys(&keys, &rule)
		}

		for _, circuitBreaker := range policy.Spec.CircuitBreakers {
			addBreakerKeys(&keys, circuitBreaker.Match)
		}
	}

	return keys
}

// addBreakerKeys adds to keys what the Node rules of the match of a circuit breaker read, for no match nothing.
func addBreakerKeys(keys *nodecache.Keys, match *incidentv1alpha1.Match) {
	if match == nil {
		return
	}

	// needed by quarantine: the fields that the circuit breakers read to count and admit the nodes of their pools
	for _, r := range slices.Concat(match.All, match.Any) {
		keys.AddNodeExpression(r.Expression)
	}
}

// addRuleKeys adds to keys what the Node rules of rule read for its stages, and the label key of its quarantine.
func addRuleKeys(keys *nodecache.Keys, rule *incidentv1alpha1.PipelineRule) {
	noStageSection := rule.Quarantine == nil &&
		rule.Drain == nil &&
		rule.LogCollection == nil &&
		rule.Remediation == nil &&
		rule.Revalidation == nil
	if noStageSection {
		return
	}

	// needed by quarantine, drainer, logcollector and remediation, also for its revalidation: the fields of Node rules
	for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
		if r.Kind == incidentv1alpha1.RuleKindNode {
			keys.AddNodeExpression(r.Expression)
		}
	}

	// needed by quarantine: the label that its rule sets on the Node
	if rule.Quarantine != nil && rule.Quarantine.Label != nil {
		keys.AddLabel(rule.Quarantine.Label.Key)
	}
}

// addNewNodeKeys adds to keys what the NewNode rules and the readiness criteria read, and the labels of the groupBy.
func addNewNodeKeys(keys *nodecache.Keys, rules []lifecyclepolicy.Rule, criteria *readiness.Criteria) {
	for _, rule := range rules {
		// needed by lifecycle: the fields that its NewNode rules read, also of the status
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			keys.AddNewNodeExpression(r.Expression)
		}

		// needed by lifecycle: the label that groups the new nodes of a rule into batches
		keys.AddLabel(rule.GroupBy)
	}

	if criteria == nil {
		return
	}

	// needed by lifecycle: the fields that the readiness criteria read, also of the status
	for _, criterion := range criteria.Items {
		keys.AddNewNodeExpression(criterion.Expression)
	}
}

// PodLabelKeys returns the pod labels that the selectors of the pod policies of the drain sections read.
func PodLabelKeys(policies *pipelinepolicy.Policies) []string {
	var keys []string

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		// needed by drainer: the label keys of the pod selectors of its pod policies
		keys = append(keys, SelectorKeys(rule.Section.Policies)...)
	}

	slices.Sort(keys)

	return slices.Compact(keys)
}

// SelectorKeys returns the label keys that the pod selectors of policies read, in no order.
func SelectorKeys(policies []incidentv1alpha1.PodPolicy) []string {
	var keys []string

	for _, policy := range policies {
		if policy.PodSelector == nil {
			continue
		}

		for key := range policy.PodSelector.MatchLabels {
			keys = append(keys, key)
		}

		for _, expression := range policy.PodSelector.MatchExpressions {
			keys = append(keys, expression.Key)
		}
	}

	return keys
}
