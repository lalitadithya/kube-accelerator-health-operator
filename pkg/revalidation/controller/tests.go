package controller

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

// decideRule returns the rule that decides on all the failures, and whether it turns the revalidation on.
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
