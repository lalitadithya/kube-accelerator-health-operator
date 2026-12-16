package evaluator

import (
	"context"
	"fmt"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Tests is the rules of the RemediationPolicies that name ValidationTests. They are the validation rule sets of the
// fault-quarantine of NVSentinel: the quarantine controller evaluates them for each failure that joins a quarantine,
// and keeps the tests of every rule that matches, until the validation of the node.
type Tests struct {
	evaluator *ruleset.Evaluator[remediationRuleSet]
}

// LoadTests reads the RemediationPolicies with reader, which reads from the API server, and compiles the rules that
// name tests, in the order of the names of the policies and of their rules. It fails when such a rule does not
// compile, so the controller does not start with a rule that it cannot apply. The controller reads them once, when it
// starts, as fault-quarantine reads its configuration.
func LoadTests(ctx context.Context, reader client.Reader) (*Tests, error) {
	list := &v1alpha1.RemediationPolicyList{}
	if err := reader.List(ctx, list); err != nil {
		return nil, fmt.Errorf("failed to list the RemediationPolicies: %w", err)
	}

	slices.SortFunc(list.Items, func(a, b v1alpha1.RemediationPolicy) int {
		return strings.Compare(a.Name, b.Name)
	})

	var ruleSets []remediationRuleSet

	for _, policy := range list.Items {
		for _, rule := range policy.Spec.Rules {
			if len(rule.Tests) > 0 {
				ruleSets = append(ruleSets, remediationRuleSet{name: policy.Name + "/" + rule.Name, rule: rule})
			}
		}
	}

	evaluator, err := ruleset.Compile(ruleSets)
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the tests of the RemediationPolicies: %w", err)
	}

	if len(ruleSets) > 0 {
		klog.FromContext(ctx).Info("Read the tests of the RemediationPolicies", "ruleSets", evaluator.Names())
	}

	return &Tests{evaluator: evaluator}, nil
}

// Matched returns the ValidationTests of each rule that matches the failure entry on node, each once and in order
// (getTestsForHealthEvent of the validation package of fault-quarantine). A rule that cannot be evaluated adds no test,
// as in fault-quarantine.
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
