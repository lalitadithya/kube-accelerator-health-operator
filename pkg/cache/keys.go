package cache

import (
	"slices"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// QuarantineNodeKeys returns the Node keys that the rules with a quarantine section read, and their label keys.
func QuarantineNodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	keys := nodecache.NewPruningKeys()

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Quarantine) {
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if r.Kind == v1alpha1.RuleKindNode {
				keys.AddNodeExpression(r.Expression)
			}
		}

		if label := rule.Section.Label; label != nil {
			keys.AddLabel(label.Key)
		}
	}

	return keys
}

// DrainerNodeKeys returns the Node fields that the Node rules of the rules with a drain section read.
// NVSentinel: node-drainer/pkg/config/rule_sets.go: NodeRuleExpressions
func DrainerNodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	var expressions []string

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if r.Kind == v1alpha1.RuleKindNode {
				expressions = append(expressions, r.Expression)
			}
		}
	}

	return nodeFieldsWithRules(expressions)
}

// RemediationNodeKeys returns the Node fields that the Node rules of the rules with a remediation section read.
func RemediationNodeKeys(policies *pipelinepolicy.Policies) nodecache.Keys {
	var expressions []string

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Remediation) {
		for _, r := range slices.Concat(rule.Match.All, rule.Match.Any) {
			if r.Kind == v1alpha1.RuleKindNode {
				expressions = append(expressions, r.Expression)
			}
		}
	}

	return nodeFieldsWithRules(expressions)
}

// nodeFieldsWithRules returns the Node fields that the Node rule expressions read, which the node cache keeps.
// NVSentinel: node-drainer/pkg/informers/informers.go: NodeFieldsWithRules
func nodeFieldsWithRules(expressions []string) nodecache.Keys {
	fields := nodecache.NewPruningKeys()

	for _, expression := range expressions {
		fields.AddNodeExpression(expression)
	}

	return fields
}

// DrainerPodLabelKeys returns the pod labels that the selectors of the pod policies of the drain sections read.
func DrainerPodLabelKeys(policies *pipelinepolicy.Policies) []string {
	var keys []string

	for _, rule := range pipelinepolicy.Rules(policies, pipelinepolicy.Drain) {
		for _, policy := range rule.Section.Policies {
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
	}

	slices.Sort(keys)

	return slices.Compact(keys)
}
