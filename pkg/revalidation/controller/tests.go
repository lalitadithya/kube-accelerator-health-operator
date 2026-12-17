package controller

// This file is the business logic of step 2 while a failure is open: it decides the tests of a node while the
// quarantine holds it. The revalidation section keeps the tests, in place of the validation annotation of the Node.

import (
	"context"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
)

// maxTests is the maximum number of tests of a revalidation, and of a ValidationRequest.
const maxTests = 16

// decideTests adds to the revalidation section the tests of each rule of the RemediationPolicies that matches an open
// failure of the Incident and its Node. A test stays after its failure ends. The decision changes only when the tests
// change. The stage adds tests only before the revalidation starts, or after the end of a quarantine cancelled it: the
// tests of a revalidation that started are the tests of its ValidationRequest.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.updateValidationAnnotation
func (r *Reconciler) decideTests(ctx context.Context, incident *v1alpha1.Incident) (*v1alpha1.RevalidationStatus,
	error) {
	recorded := incident.Status.Revalidation

	condition := meta.FindStatusCondition(incident.Status.Conditions, v1alpha1.ConditionRevalidated)
	if (condition != nil && condition.Reason != v1alpha1.ReasonCancelled) || r.tests.Empty() {
		return recorded, nil
	}

	node, err := nodecache.ReadForRules(ctx, r.nodes, incident.Name)
	if apierrors.IsNotFound(err) {
		return recorded, nil // the Node of the quarantine is gone, and the rules cannot read it
	}

	if err != nil {
		return recorded, err
	}

	current := &v1alpha1.RevalidationStatus{}
	if recorded != nil {
		current = recorded
	}

	tests := r.addOpenFailureTests(ctx, incident, node, current.Tests)
	if slices.Equal(tests, current.Tests) {
		return recorded, nil
	}

	revalidation := current.DeepCopy()
	revalidation.Tests = tests

	klog.FromContext(ctx).V(2).Info("Decided the tests of the node", "node", incident.Name, "tests", tests)

	return revalidation, nil
}

// addOpenFailureTests adds to kept the tests of each rule that matches an open failure of the Incident on node.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.UpdateQuarantineValidationAnnotation
func (r *Reconciler) addOpenFailureTests(ctx context.Context, incident *v1alpha1.Incident, node *corev1.Node,
	kept []string) []string {
	tests := kept

	for i := range incident.Spec.Incidents {
		entry := &incident.Spec.Incidents[i]
		if entry.Status == metav1.ConditionTrue {
			tests = mergeTests(tests, r.tests.Matched(ctx, entry, node))
		}
	}

	return tests
}

// mergeTests adds the tests of a failure to the tests of a revalidation. It keeps each test once, sorts the tests, and
// keeps the first maxTests.
// NVSentinel: fault-quarantine/pkg/validation/validation.go: ValidationClient.FetchValidationTestsFromQuarantineSession
func mergeTests(kept, added []string) []string {
	tests := slices.Clone(kept)

	for _, test := range added {
		if !slices.Contains(tests, test) {
			tests = append(tests, test)
		}
	}

	slices.Sort(tests)

	if len(tests) > maxTests {
		tests = tests[:maxTests]
	}

	return tests
}
