package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testLabelValue is the value of the label incidentv1alpha1.ValidationTestLabel of each test object and Job pod.
const testLabelValue = "true"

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

	if !slices.Contains(r.Tests.gvks(), attemptGVK(attempt)) {
		logger.V(2).Info("No loaded test has the kind of the test object of an attempt",
			"kind", attempt.ObjectKind,
			"object", attempt.ObjectName)

		return nil, nil
	}

	testObject := &unstructured.Unstructured{}
	testObject.SetGroupVersionKind(attemptGVK(attempt))

	key := types.NamespacedName{Name: attempt.ObjectName, Namespace: r.Namespace}

	err := r.testObjectReader().Get(ctx, key, testObject)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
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
	if !slices.Contains(r.Tests.gvks(), attemptGVK(attempt)) {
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
	validationTest *test,
	attempt *incidentv1alpha1.AttemptStatus,
) (succeeded bool, failed bool, report testReport, err error) {
	objectName := attempt.ObjectName

	testObject := &unstructured.Unstructured{}
	testObject.SetGroupVersionKind(attemptGVK(attempt))

	key := types.NamespacedName{Name: objectName, Namespace: r.Namespace}

	err = r.testObjectReader().Get(ctx, key, testObject)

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

	if err != nil {
		return false, false, testReport{}, fmt.Errorf("failed to read %s %s: %w", attempt.ObjectKind, objectName, err)
	}

	var done bool

	switch validationTest.kind {
	case kindJob:
		done, report, err = jobReport(testObject)
	case kindPod:
		done, report, err = podObjectReport(testObject)
	case kindRunner:
		done, report, err = runnerReport(ctx, validationTest, testObject)
	}

	if err != nil {
		return false, false, testReport{}, fmt.Errorf(
			"failed to read the report of %s %s: %w",
			validationTest.gvk.Kind,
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

// runnerReport reads the outcome of a run from a condition of a test runner resource, and passIf on a passed run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func runnerReport(
	ctx context.Context,
	validationTest *test,
	testObject *unstructured.Unstructured,
) (bool, testReport, error) {
	status, _, err := unstructured.NestedMap(testObject.Object, "status")
	if err != nil {
		return false, testReport{}, fmt.Errorf(
			"failed to read the status of %s %s: %w",
			validationTest.gvk.Kind,
			testObject.GetName(),
			err,
		)
	}

	conditions, _, err := unstructured.NestedSlice(status, "conditions")
	if err != nil {
		return false, testReport{}, fmt.Errorf(
			"failed to read status.conditions of %s %s: %w",
			validationTest.gvk.Kind,
			testObject.GetName(),
			err,
		)
	}

	success := validationTest.spec.SuccessCondition
	failure := validationTest.spec.FailureCondition

	for _, raw := range conditions {
		condition, ok := raw.(map[string]any)
		if !ok {
			continue
		}

		conditionType, _ := condition["type"].(string)
		statusText, _ := condition["status"].(string)
		conditionStatus := metav1.ConditionStatus(statusText)
		conditionMessage, _ := condition["message"].(string)

		if conditionType == success.Type && conditionStatus == success.Status {
			report := testReport{outcome: incidentv1alpha1.ValidationOutcomePassed, message: conditionMessage}
			if validationTest.passIf != nil {
				report = applyPassIf(ctx, validationTest, status, report)
			}

			return true, report, nil
		}

		if conditionType == failure.Type && conditionStatus == failure.Status {
			return true, testReport{outcome: incidentv1alpha1.ValidationOutcomeFailed, message: conditionMessage}, nil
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
	validationTest, _ := r.testOf(group)

	var (
		testObject *unstructured.Unstructured
		err        error
	)

	switch validationTest.kind {
	case kindJob:
		testObject, err = renderJob(validationTest, group.Nodes[0], validationRequest.Spec.PriorityClassName)
	case kindPod:
		testObject, err = renderPod(validationTest, group.Nodes[0], validationRequest.Spec.PriorityClassName)
	case kindRunner:
		testObject = validationTest.template.DeepCopy()
		testObject.SetLabels(withTestLabel(testObject.GetLabels()))
		err = unstructured.SetNestedStringSlice(testObject.Object, group.Nodes, validationTest.nodesPath...)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to render the template of test %s: %w", validationTest.name, err)
	}

	testObject.SetGroupVersionKind(validationTest.gvk)
	testObject.SetName(attemptObjectName(validationRequest.Name, group.Name, len(group.Attempts)+1))
	testObject.SetNamespace(r.Namespace)

	return testObject, nil
}

// renderJob returns the Job of the template of a test, which runs once on node, with no retry and no TTL.
func renderJob(validationTest *test, nodeName, priorityClassName string) (*unstructured.Unstructured, error) {
	job := &batchv1.Job{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(validationTest.template.Object, job)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the Job: %w", err)
	}

	job.Labels = withTestLabel(job.Labels)
	job.Spec.Template.Labels = withTestLabel(job.Spec.Template.Labels)
	job.Spec.ActiveDeadlineSeconds = deadlineSeconds(validationTest.spec.Timeout.Duration)
	job.Spec.BackoffLimit = ptr.To[int32](0)
	job.Spec.TTLSecondsAfterFinished = nil
	renderPodSpec(&job.Spec.Template.Spec, nodeName, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the Job: %w", err)
	}

	return &unstructured.Unstructured{Object: object}, nil
}

// renderPod returns the Pod of the template of a test, which runs once on node.
func renderPod(validationTest *test, nodeName, priorityClassName string) (*unstructured.Unstructured, error) {
	pod := &corev1.Pod{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(validationTest.template.Object, pod)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the Pod: %w", err)
	}

	pod.Labels = withTestLabel(pod.Labels)
	pod.Spec.ActiveDeadlineSeconds = deadlineSeconds(validationTest.spec.Timeout.Duration)
	renderPodSpec(&pod.Spec, nodeName, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the Pod: %w", err)
	}

	return &unstructured.Unstructured{Object: object}, nil
}

// deadlineSeconds returns timeout in whole seconds, rounded up, so that a run gets at least the time of its timeout.
func deadlineSeconds(timeout time.Duration) *int64 {
	return ptr.To(int64((timeout + time.Second - 1) / time.Second))
}

// withTestLabel returns labels with the label of a test object: the cache selects it, and the drain skips a test pod.
func withTestLabel(labels map[string]string) map[string]string {
	if labels == nil {
		labels = map[string]string{}
	}

	labels[incidentv1alpha1.ValidationTestLabel] = testLabelValue

	return labels
}

// renderPodSpec binds a test pod to node for one run, and sets its tolerations and its priority class.
func renderPodSpec(spec *corev1.PodSpec, nodeName, priorityClassName string) {
	spec.NodeName = nodeName
	spec.RestartPolicy = corev1.RestartPolicyNever
	spec.Tolerations = append(spec.Tolerations, corev1.Toleration{
		Operator: corev1.TolerationOpExists,
		Effect:   corev1.TaintEffectNoExecute,
	})

	if priorityClassName != "" {
		spec.PriorityClassName = priorityClassName
		spec.Priority = nil
	}
}

// attemptObjectName returns the name of the test object of an attempt, a DNS-1123 label: <request>-<group>-<attempt>.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: attemptObjectName
func attemptObjectName(validationRequestName, testGroupName string, attemptNumber int) string {
	attemptSuffix := fmt.Sprintf("-%d", attemptNumber)
	baseObjectName := fmt.Sprintf("%s-%s", validationRequestName, testGroupName)
	maxBaseObjectName := validation.DNS1123LabelMaxLength - len(attemptSuffix)

	return hashTruncate(baseObjectName, maxBaseObjectName) + attemptSuffix
}

// hashTruncate returns base, or its start and an 8-character hash of base when base is longer than maxBase.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: hashTruncate
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: hashTruncateTrimmed
func hashTruncate(base string, maxBase int) string {
	if len(base) <= maxBase {
		return base
	}

	hasher := fnv.New32a()
	hasher.Write([]byte(base))
	hash := fmt.Sprintf("%08x", hasher.Sum32())

	return fmt.Sprintf("%s-%s", base[:maxBase-len(hash)-1], hash)
}
