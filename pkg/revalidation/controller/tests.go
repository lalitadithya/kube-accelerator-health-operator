package controller

// This file is the business logic of step 2 while a failure is open: it decides the tests of a node while the
// quarantine holds it. The revalidation section keeps the decision, in place of the validation annotation of the Node.

import (
	"context"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
)

// decideTests decides the revalidation while a failure is open. The rule with the highest priority that matches an
// open failure and its Node, and that has a revalidation section, decides: its tests, or no test for `enabled: false`.
// A later decision replaces the recorded one only for a rule that comes first in the order of evaluation. Thus the
// decision stays after its failures end, and the node gets the tests of the most important failure of the quarantine.
// The stage decides only before the revalidation starts: the tests of a revalidation that started are the tests of its
// ValidationRequest.
//
// A rule that fails to evaluate does not match, and a retry cannot fix it. Thus the stage logs the error, and the next
// rule decides, as fault-quarantine does for its validation rules.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.updateValidationAnnotation
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.getTestsForHealthEvent
func (r *Reconciler) decideTests(ctx context.Context, incident *v1alpha1.Incident) (*v1alpha1.RevalidationStatus,
	error) {
	recorded := incident.Status.Revalidation

	if meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated) != nil || !r.hasRules {
		return recorded, nil
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return recorded, nil // the Node of the quarantine is gone, and the rules cannot read it
	}

	if err != nil {
		return recorded, err
	}

	rule, err := pipelinepolicy.Decide(r.policies, pipelinepolicy.Revalidation, pipelinepolicy.OpenFailures(incident),
		node)
	if err != nil {
		klog.FromContext(ctx).Error(err, "Rule evaluation failed", "node", incident.Name)
	}

	if rule.Section == nil || (recorded != nil && recorded.RuleSet != "" &&
		!r.policies.Precedes(rule.Name, recorded.RuleSet)) {
		return recorded, nil
	}

	revalidation := withRule(recorded, rule)

	klog.FromContext(ctx).V(2).Info("Decided the tests of the node", "node", incident.Name, "rule", rule.Name,
		"tests", revalidation.Tests)

	return revalidation, nil
}

// withRule returns the recorded revalidation section with the decision of rule: its name, and its tests, or no test
// for `enabled: false`. A nil recorded section gives a new section.
func withRule(recorded *v1alpha1.RevalidationStatus,
	rule pipelinepolicy.Decision[v1alpha1.RevalidationSection]) *v1alpha1.RevalidationStatus {
	revalidation := &v1alpha1.RevalidationStatus{}
	if recorded != nil {
		revalidation = recorded.DeepCopy()
	}

	revalidation.RuleSet = rule.Name
	revalidation.Tests = nil

	if rule.Section.Enabled {
		for _, test := range rule.Section.Tests {
			revalidation.Tests = append(revalidation.Tests, test.Name)
		}
	}

	return revalidation
}
