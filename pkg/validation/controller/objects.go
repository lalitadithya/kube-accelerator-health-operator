package controller

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go

import (
	"context"
	"fmt"
	"slices"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validation/testobject"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// deleteTestObject deletes a test object in the foreground, with its UID and resourceVersion as preconditions.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.cancelProviderObject
func (r *Reconciler) deleteTestObject(ctx context.Context, object *unstructured.Unstructured) error {
	if object.GetDeletionTimestamp() != nil {
		return nil
	}

	uid, version := object.GetUID(), object.GetResourceVersion()
	preconditions := client.Preconditions{UID: &uid, ResourceVersion: &version}
	foreground := client.PropagationPolicy(metav1.DeletePropagationForeground)

	err := r.Delete(ctx, object.DeepCopy(), foreground, preconditions)
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to delete %s %s: %w", object.GetKind(), object.GetName(), err)
	}

	return nil
}

// ownedTestObject reads the test object of attempt that the request controls, of the kind of a loaded test, or nil.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.ownedProviderObject
func (r *Reconciler) ownedTestObject(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	attempt *incidentv1alpha1.AttemptStatus,
) (*unstructured.Unstructured, error) {
	logger := klog.FromContext(ctx)

	if !slices.Contains(r.Tests.GVKs(), attemptGVK(attempt)) {
		logger.V(2).Info("No loaded test has the kind of the test object of an attempt",
			"kind", attempt.ObjectKind,
			"object", attempt.ObjectName)

		return nil, nil
	}

	testObject := &unstructured.Unstructured{}
	testObject.SetGroupVersionKind(attemptGVK(attempt))

	key := types.NamespacedName{Name: attempt.ObjectName, Namespace: r.Namespace}

	err := r.testObjectReader().Get(ctx, key, testObject)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}

		return nil, fmt.Errorf("failed to read %s %s: %w", attempt.ObjectKind, attempt.ObjectName, err)
	}

	if !metav1.IsControlledBy(testObject, validationRequest) {
		logger.V(2).Info("Another object controls the test object of an attempt",
			"kind", attempt.ObjectKind,
			"object", attempt.ObjectName)

		return nil, nil
	}

	return testObject, nil
}

// testObjectRemains reports whether the test object of attempt still exists, also a new one that the cache lacks.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.awaitingProviderDeletion
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_identity.go: ValidationRequestReconciler.trustedProviderKinds
func (r *Reconciler) testObjectRemains(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	attempt *incidentv1alpha1.AttemptStatus,
) (bool, error) {
	if !slices.Contains(r.Tests.GVKs(), attemptGVK(attempt)) {
		return false, fmt.Errorf(
			"no loaded test has the kind %s of the test object %s",
			attempt.ObjectKind,
			attempt.ObjectName,
		)
	}

	object, err := r.ownedTestObject(ctx, validationRequest, attempt)
	if err != nil {
		return false, fmt.Errorf("failed to read the test object of an attempt: %w", err)
	}

	return object != nil || r.newObjects.notCachedYet(attempt.ObjectName), nil
}

// lastAttempt returns the last attempt of group, when the attempt has a test object.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: cancellationObjectNames
func lastAttempt(group *incidentv1alpha1.TestGroupStatus) (*incidentv1alpha1.AttemptStatus, bool) {
	if len(group.Attempts) == 0 {
		return nil, false
	}

	attempt := &group.Attempts[len(group.Attempts)-1]

	return attempt, attempt.ObjectName != ""
}

// attemptGVK returns the kind of the test object of attempt, as the attempt records it.
func attemptGVK(attempt *incidentv1alpha1.AttemptStatus) schema.GroupVersionKind {
	return schema.FromAPIVersionAndKind(attempt.ObjectAPIVersion, attempt.ObjectKind)
}

// checkTestGroupObjectStatus reads the test object of an attempt, and its report when it ended.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func (r *Reconciler) checkTestGroupObjectStatus(
	ctx context.Context,
	validationTest *validationtests.Test,
	attempt *incidentv1alpha1.AttemptStatus,
) (succeeded bool, failed bool, report testReport, err error) {
	objectName := attempt.ObjectName

	testObject := &unstructured.Unstructured{}
	testObject.SetGroupVersionKind(attemptGVK(attempt))

	key := types.NamespacedName{Name: objectName, Namespace: r.Namespace}

	err = r.testObjectReader().Get(ctx, key, testObject)
	if err != nil {
		notCachedYet := apierrors.IsNotFound(err) && r.newObjects.notCachedYet(objectName)
		if notCachedYet {
			return false, false, testReport{}, nil
		}

		if apierrors.IsNotFound(err) {
			return false, true, testReport{
				outcome: incidentv1alpha1.ValidationOutcomeUnknown,
				message: fmt.Sprintf("%s %s no longer exists", attempt.ObjectKind, objectName),
			}, nil
		}

		return false, false, testReport{}, fmt.Errorf("failed to read %s %s: %w", attempt.ObjectKind, objectName, err)
	}

	done, report, err := conditionReport(ctx, validationTest, testObject)
	if err != nil {
		return false, false, testReport{}, fmt.Errorf(
			"failed to read the report of %s %s: %w",
			validationTest.GVK.Kind,
			objectName,
			err,
		)
	}

	if !done {
		return false, false, testReport{}, nil
	}

	passed := report.outcome == incidentv1alpha1.ValidationOutcomePassed

	return passed, !passed, report, nil
}

// conditionReport reads the outcome of a run from the conditions of the test in status.conditions, then passIf.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func conditionReport(
	ctx context.Context,
	validationTest *validationtests.Test,
	testObject *unstructured.Unstructured,
) (bool, testReport, error) {
	status, _, err := unstructured.NestedMap(testObject.Object, "status")
	if err != nil {
		return false, testReport{}, fmt.Errorf(
			"failed to read the status of %s %s: %w",
			validationTest.GVK.Kind,
			testObject.GetName(),
			err,
		)
	}

	conditions, _, err := unstructured.NestedSlice(status, "conditions")
	if err != nil {
		return false, testReport{}, fmt.Errorf(
			"failed to read status.conditions of %s %s: %w",
			validationTest.GVK.Kind,
			testObject.GetName(),
			err,
		)
	}

	success := validationTest.Spec.SuccessCondition
	failure := validationTest.Spec.FailureCondition

	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok {
			continue
		}

		conditionType, _ := condition["type"].(string)
		statusText, _ := condition["status"].(string)
		conditionStatus := metav1.ConditionStatus(statusText)
		conditionMessage, _ := condition["message"].(string)
		message := truncateMessage(conditionMessage)

		if conditionType == success.Type && conditionStatus == success.Status {
			report := testReport{outcome: incidentv1alpha1.ValidationOutcomePassed, message: message}
			if validationTest.PassIf != nil {
				report = applyPassIf(ctx, validationTest, status, report)
			}

			return true, report, nil
		}

		if conditionType == failure.Type && conditionStatus == failure.Status {
			return true, testReport{outcome: incidentv1alpha1.ValidationOutcomeFailed, message: message}, nil
		}
	}

	return false, testReport{}, nil
}

// renderTestGroupObject builds the test object of the next attempt of group from the template of the test of group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.renderTestGroupObject
func (r *Reconciler) renderTestGroupObject(
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
) (*unstructured.Unstructured, error) {
	validationTest, _ := r.Tests.Get(group.Tests[0])

	var (
		testObject *unstructured.Unstructured
		err        error
	)

	switch validationTest.Kind {
	case validationtests.KindJob:
		testObject, err = testobject.RenderJob(validationTest, group.Nodes[0], validationRequest.Spec.PriorityClassName)
	case validationtests.KindRunner:
		testObject = validationTest.Template.DeepCopy()
		testObject.SetLabels(testobject.WithLabel(testObject.GetLabels()))
		err = unstructured.SetNestedStringSlice(testObject.Object, group.Nodes, validationTest.NodesPath...)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to render the template of test %s: %w", validationTest.Name, err)
	}

	testObject.SetGroupVersionKind(validationTest.GVK)
	testObject.SetName(testobject.AttemptObjectName(validationRequest.Name, group.Name, len(group.Attempts)+1))
	testObject.SetNamespace(r.Namespace)

	return testObject, nil
}
