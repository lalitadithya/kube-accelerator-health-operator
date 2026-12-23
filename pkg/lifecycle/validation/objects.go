package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go

import (
	"context"
	"fmt"
	"hash/fnv"
	"slices"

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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// deleteTestObject deletes a cached test resource in the foreground, with its UID and resourceVersion as preconditions.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.cancelProviderObject
func (r *Reconciler) deleteTestObject(ctx context.Context, cached *unstructured.Unstructured) error {
	if cached.GetDeletionTimestamp() != nil {
		return nil
	}

	uid, version := cached.GetUID(), cached.GetResourceVersion()
	preconditions := client.Preconditions{UID: &uid, ResourceVersion: &version}
	foreground := client.PropagationPolicy(metav1.DeletePropagationForeground)

	if err := r.Delete(ctx, cached.DeepCopy(), foreground, preconditions); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to delete %s %s: %w", cached.GetKind(), cached.GetName(), err)
	}

	return nil
}

// ownedTestObject returns the cached test resource of attempt that the request controls, of a kind that the cache has.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.ownedProviderObject
func (r *Reconciler) ownedTestObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	attempt *v1alpha1.AttemptStatus) (*unstructured.Unstructured, error) {
	if !slices.Contains(r.Tests.gvks(), attemptGVK(attempt)) {
		klog.FromContext(ctx).V(2).Info("No loaded test has the kind of the test resource of an attempt", "kind",
			attempt.ObjectKind, "object", attempt.ObjectName)

		return nil, nil
	}

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(attemptGVK(attempt))

	err := r.TestObjects.Get(ctx, types.NamespacedName{Name: attempt.ObjectName, Namespace: r.Namespace}, u)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}

	if err != nil {
		return nil, fmt.Errorf("failed to read %s %s from the cache: %w", attempt.ObjectKind, attempt.ObjectName, err)
	}

	if !metav1.IsControlledBy(u, vr) {
		klog.FromContext(ctx).V(2).Info("Another object controls the test resource of an attempt", "kind",
			attempt.ObjectKind, "object", attempt.ObjectName)

		return nil, nil
	}

	return u, nil
}

// testObjectRemains reports whether the test resource of attempt still exists, in the cache or else in the API server.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.ownedProviderObject
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_identity.go: ValidationRequestReconciler.trustedProviderKinds
func (r *Reconciler) testObjectRemains(ctx context.Context, vr *v1alpha1.ValidationRequest,
	attempt *v1alpha1.AttemptStatus) (bool, error) {
	if !slices.Contains(r.Tests.gvks(), attemptGVK(attempt)) {
		return false, fmt.Errorf("no loaded test has the kind %s of the test resource %s: restore the test, or "+
			"delete the request", attempt.ObjectKind, attempt.ObjectName)
	}

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(attemptGVK(attempt))

	exists, err := kubeclient.GetCachedOrLive(ctx, r.TestObjects, r.APIReader,
		types.NamespacedName{Name: attempt.ObjectName, Namespace: r.Namespace}, u)
	if err != nil {
		return false, fmt.Errorf("failed to read the test resource of an attempt: %w", err)
	}

	return exists && metav1.IsControlledBy(u, vr), nil
}

// lastAttempt returns the last attempt of group, when the attempt has a test resource.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: cancellationObjectNames
func lastAttempt(group *v1alpha1.TestGroupStatus) (*v1alpha1.AttemptStatus, bool) {
	if len(group.Attempts) == 0 {
		return nil, false
	}

	attempt := &group.Attempts[len(group.Attempts)-1]

	return attempt, attempt.ObjectName != ""
}

// attemptGVK returns the kind of the test resource of attempt, as the attempt records it.
func attemptGVK(attempt *v1alpha1.AttemptStatus) schema.GroupVersionKind {
	return schema.FromAPIVersionAndKind(attempt.ObjectAPIVersion, attempt.ObjectKind)
}

// checkTestGroupObjectStatus reads the test resource of an attempt from the API server, and its report when it ended.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func (r *Reconciler) checkTestGroupObjectStatus(ctx context.Context, testCfg *test,
	attempt *v1alpha1.AttemptStatus) (succeeded bool, failed bool, report testReport, err error) {
	objectName := attempt.ObjectName

	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(attemptGVK(attempt))

	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return false, true, testReport{
				outcome: v1alpha1.ValidationOutcomeUnknown,
				message: fmt.Sprintf("%s %s no longer exists", attempt.ObjectKind, objectName),
			}, nil
		}

		return false, false, testReport{}, fmt.Errorf("failed to read %s %s: %w", attempt.ObjectKind, objectName, err)
	}

	var done bool

	switch testCfg.kind {
	case kindJob:
		done, report, err = r.jobReport(ctx, u)
	case kindPod:
		done, report, err = podObjectReport(u)
	case kindRunner:
		done, report, err = runnerReport(testCfg, u)
	}

	if err != nil {
		return false, false, testReport{}, fmt.Errorf("failed to read the report of %s %s: %w", testCfg.gvk.Kind,
			objectName, err)
	}

	if !done {
		return false, false, testReport{}, nil
	}

	if testCfg.kind != kindRunner {
		report = applyPassIf(testCfg, report)
	}

	return report.outcome == v1alpha1.ValidationOutcomePassed, report.outcome != v1alpha1.ValidationOutcomePassed,
		report, nil
}

// runnerReport reads the outcome of a run from the success or the failure condition of a test runner resource.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func runnerReport(testCfg *test, u *unstructured.Unstructured) (bool, testReport, error) {
	conditions, _, err := unstructured.NestedSlice(u.Object, "status", "conditions")
	if err != nil {
		return false, testReport{}, fmt.Errorf("failed to read status.conditions of %s %s: %w", testCfg.gvk.Kind,
			u.GetName(), err)
	}

	for _, raw := range conditions {
		cond, ok := raw.(map[string]any)
		if !ok {
			continue
		}

		condType, _ := cond["type"].(string)
		condStatusStr, _ := cond["status"].(string)
		condStatus := metav1.ConditionStatus(condStatusStr)
		condMessage, _ := cond["message"].(string)

		switch {
		case condType == testCfg.spec.SuccessCondition.Type && condStatus == testCfg.spec.SuccessCondition.Status:
			return true, testReport{outcome: v1alpha1.ValidationOutcomePassed, message: condMessage}, nil
		case condType == testCfg.spec.FailureCondition.Type && condStatus == testCfg.spec.FailureCondition.Status:
			return true, testReport{outcome: v1alpha1.ValidationOutcomeFailed, message: condMessage}, nil
		}
	}

	return false, testReport{}, nil
}

// renderTestGroupObject builds the test resource of the next attempt of group from the template of the test of group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.renderTestGroupObject
func (r *Reconciler) renderTestGroupObject(vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus) (*unstructured.Unstructured, error) {
	testCfg, _ := r.testOf(group)

	var (
		u   *unstructured.Unstructured
		err error
	)

	switch testCfg.kind {
	case kindJob:
		u, err = renderJob(testCfg, group.Nodes[0], vr.Spec.PriorityClassName)
	case kindPod:
		u, err = renderPod(testCfg, group.Nodes[0], vr.Spec.PriorityClassName)
	case kindRunner:
		u = testCfg.template.DeepCopy()
		err = unstructured.SetNestedStringSlice(u.Object, group.Nodes, testCfg.nodesPath...)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to render the template of test %s: %w", testCfg.name, err)
	}

	u.SetGroupVersionKind(testCfg.gvk)
	u.SetName(attemptObjectName(vr.Name, group.Name, len(group.Attempts)+1))
	u.SetNamespace(r.Namespace)

	return u, nil
}

// renderJob returns the Job of the template of a test, which runs once on node, with no retry and no TTL.
func renderJob(testCfg *test, node, priorityClassName string) (*unstructured.Unstructured, error) {
	job := &batchv1.Job{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(testCfg.template.Object, job); err != nil {
		return nil, fmt.Errorf("failed to decode the Job: %w", err)
	}

	job.Spec.ActiveDeadlineSeconds = ptr.To(int64(testCfg.spec.Timeout.Seconds()))
	job.Spec.BackoffLimit = ptr.To[int32](0)
	job.Spec.TTLSecondsAfterFinished = nil
	renderPodSpec(&job.Spec.Template.Spec, node, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the Job: %w", err)
	}

	return &unstructured.Unstructured{Object: object}, nil
}

// renderPod returns the Pod of the template of a test, which runs once on node.
func renderPod(testCfg *test, node, priorityClassName string) (*unstructured.Unstructured, error) {
	pod := &corev1.Pod{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(testCfg.template.Object, pod); err != nil {
		return nil, fmt.Errorf("failed to decode the Pod: %w", err)
	}

	pod.Spec.ActiveDeadlineSeconds = ptr.To(int64(testCfg.spec.Timeout.Seconds()))
	renderPodSpec(&pod.Spec, node, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the Pod: %w", err)
	}

	return &unstructured.Unstructured{Object: object}, nil
}

// renderPodSpec binds a test pod to node for one run, and sets its tolerations and its priority class.
func renderPodSpec(spec *corev1.PodSpec, node, priorityClassName string) {
	spec.NodeName = node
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

// attemptObjectName returns the name of the test resource of an attempt, a DNS-1123 label: <request>-<group>-<attempt>.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: attemptObjectName
func attemptObjectName(vrName, grpName string, attemptNumber int) string {
	attemptSuffix := fmt.Sprintf("-%d", attemptNumber)
	baseObjectName := fmt.Sprintf("%s-%s", vrName, grpName)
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

	h := fnv.New32a()
	h.Write([]byte(base))
	hash := fmt.Sprintf("%08x", h.Sum32())

	return fmt.Sprintf("%s-%s", base[:maxBase-len(hash)-1], hash)
}
