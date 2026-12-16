package evaluator

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Tests holds the rules of the RemediationPolicies that name ValidationTests, in place of the validation rule sets of
// fault-quarantine. The quarantine controller evaluates them for each failure that joins a quarantine, and keeps the
// tests of each rule that matches.
type Tests struct {
	evaluator *ruleset.Evaluator[remediationRuleSet]
}

// LoadTests reads the RemediationPolicies from the API server with reader, and compiles the rules that name tests. It
// fails when such a rule does not compile, so the controller does not start with a rule that it cannot apply. The
// quarantine controller calls it once, when it starts, as fault-quarantine reads its configuration.
func LoadTests(ctx context.Context, reader client.Reader) (*Tests, error) {
	ruleSets, evaluator, err := loadRuleSets(ctx, reader, func(rule v1alpha1.RemediationRule) bool {
		return len(rule.Tests) > 0
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the tests of the RemediationPolicies: %w", err)
	}

	if len(ruleSets) > 0 {
		klog.FromContext(ctx).Info("Read the tests of the RemediationPolicies", "ruleSets", evaluator.Names())
	}

	return &Tests{evaluator: evaluator}, nil
}

// Matched returns the ValidationTests of each rule that matches the failure entry on node, sorted and each once. It
// ports getTestsForHealthEvent of fault-quarantine. A rule with an evaluation error adds no test.
func (t *Tests) Matched(ctx context.Context, entry *v1alpha1.IncidentEntry, node *corev1.Node) []string {
	matching, err := t.evaluator.Matching(ruleset.Input{Entry: entry, Node: node})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error evaluating the tests of a rule set", "node", node.Name,
			"failure", entry.Type)
	}

	var tests []string

	for _, ruleSet := range matching {
		for _, test := range ruleSet.rule.Tests {
			if !slices.Contains(tests, test.Name) {
				tests = append(tests, test.Name)
			}
		}
	}

	slices.Sort(tests)

	return tests
}
