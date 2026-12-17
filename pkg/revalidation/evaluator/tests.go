// Package evaluator gives the revalidation stage the tests of the rules of the RemediationPolicies that match a
// failure. The rules replace the validation rule sets of fault-quarantine. The stage reads only the tests of the rules:
// the remediation stage decides the remediations with the other fields.
package evaluator

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediationpolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// Tests holds the rules of the RemediationPolicies that name ValidationTests. The revalidation controller evaluates
// them for each open failure while the quarantine holds the node, and keeps the tests of each rule that matches.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient
type Tests struct {
	evaluator *ruleset.Evaluator[remediationpolicy.RuleSet]
}

// LoadTests reads the RemediationPolicies from the API server with reader, and compiles the rules that name tests. It
// fails when such a rule does not compile, so the controller does not start with a rule that it cannot apply. The
// revalidation controller calls it once, when it starts, as fault-quarantine reads its configuration.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: NewValidationClientWithDrainCheck
func LoadTests(ctx context.Context, reader client.Reader) (*Tests, error) {
	ruleSets, evaluator, err := remediationpolicy.Load(ctx, reader, func(rule v1alpha1.RemediationRule) bool {
		return len(rule.Tests) > 0
	})
	if err != nil {
		return nil, fmt.Errorf("failed to initialize the tests of the RemediationPolicies: %w", err)
	}

	if len(ruleSets) == 0 {
		klog.FromContext(ctx).Info("No rule of the RemediationPolicies names a test: the revalidation controller " +
			"validates no node")
	} else {
		klog.FromContext(ctx).Info("Read the tests of the RemediationPolicies", "ruleSets", evaluator.Names())
	}

	return &Tests{evaluator: evaluator}, nil
}

// Empty reports whether no rule names a test. Then no failure has a test, and the stage needs no Node.
func (t *Tests) Empty() bool {
	return len(t.evaluator.Names()) == 0
}

// Matched returns the ValidationTests of each rule that matches the failure entry on node, sorted and each once. A rule
// with an evaluation error adds no test.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (t *Tests) Matched(ctx context.Context, entry *v1alpha1.IncidentEntry, node *corev1.Node) []string {
	matching, err := t.evaluator.Matching(ruleset.Input{Entry: entry, Node: node})
	if err != nil {
		klog.FromContext(ctx).Error(err, "Error evaluating the tests of a rule set", "node", node.Name,
			"failure", entry.Type)
	}

	var tests []string

	for _, ruleSet := range matching {
		for _, test := range ruleSet.Rule.Tests {
			if !slices.Contains(tests, test.Name) {
				tests = append(tests, test.Name)
			}
		}
	}

	slices.Sort(tests)

	return tests
}
