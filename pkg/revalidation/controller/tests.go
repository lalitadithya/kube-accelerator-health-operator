package controller

// This file is the decision of the tests of a node: the rule of the PipelinePolicies that decides the revalidation, on
// all the failures of the spec. The stage decides once, after the resolution of the failures, when the remediation is
// done. The revalidation section keeps the decision, in place of the validation annotation of the Node.

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// revalidationRule is the rule of the PipelinePolicies that decides the revalidation, with its revalidation section.
type revalidationRule = pipelinepolicy.Decision[v1alpha1.RevalidationSection]

// decideRule returns the rule with the highest priority that matches a failure of the Incident and its Node, and that
// has a revalidation section. The rules read all the failures of the spec, the resolved ones too: the incident service
// keeps the impact of a resolved failure. It reports whether the rule turns the revalidation on. A Node that does not
// exist turns nothing on.
//
// A rule that fails to evaluate could have won. The stage then decides nothing, and the pass returns the error: it
// fails until the PipelinePolicies or the failures change. fault-quarantine lets the next rule decide instead.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.updateValidationAnnotation
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (r *Reconciler) decideRule(ctx context.Context, incident *v1alpha1.Incident) (revalidationRule, bool, error) {
	if !r.hasRules {
		return revalidationRule{}, false, nil
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return revalidationRule{}, false, nil
	}

	if err != nil {
		return revalidationRule{}, false, err
	}

	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Revalidation, pipelinepolicy.AllFailures(incident),
		node)
	if err != nil {
		return revalidationRule{}, false, fmt.Errorf("failed to decide the tests of node %s: %w", incident.Name, err)
	}

	return rule, rule.Section != nil && rule.Section.Enabled, nil
}

// testNames returns the names of the tests of the revalidation section of rule.
func testNames(rule revalidationRule) []string {
	var tests []string

	for _, test := range rule.Section.Tests {
		tests = append(tests, test.Name)
	}

	return tests
}
