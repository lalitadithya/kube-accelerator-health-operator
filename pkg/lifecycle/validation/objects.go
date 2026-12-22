package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go

import (
	"context"
	"fmt"
	"hash/fnv"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// deleteTestGroupObject deletes the test resource of a finished attempt, in the foreground.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.deleteTestGroupObject
func (r *Reconciler) deleteTestGroupObject(ctx context.Context, testCfg *test, objectName string) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)
	u.SetName(objectName)
	u.SetNamespace(r.Namespace)

	deleteOpt := client.PropagationPolicy(metav1.DeletePropagationForeground)
	if err := r.Delete(ctx, u, deleteOpt); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("failed to delete %s %s: %w", testCfg.gvk.Kind, objectName, err)
	}

	return nil
}

// checkTestGroupObjectDeleted reports whether the cache no longer has the test resource objectName.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectDeleted
func (r *Reconciler) checkTestGroupObjectDeleted(ctx context.Context, testCfg *test,
	objectName string) (bool, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)

	if err := r.TestObjects.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		return false, fmt.Errorf("failed to read %s %s from the cache: %w", testCfg.gvk.Kind, objectName, err)
	}

	return false, nil
}

// checkTestGroupObjectStatus reads the test resource of an attempt from the API server, and its report when it ended.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func (r *Reconciler) checkTestGroupObjectStatus(ctx context.Context, testCfg *test,
	objectName string) (succeeded bool, failed bool, report testReport, err error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)

	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return false, true, testReport{
				outcome: v1alpha1.ValidationOutcomeUnknown,
				message: fmt.Sprintf("%s %s no longer exists", testCfg.gvk.Kind, objectName),
			}, nil
		}

		return false, false, testReport{}, fmt.Errorf("failed to read %s %s: %w", testCfg.gvk.Kind, objectName, err)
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

	if timeout := testCfg.timeout(); timeout > 0 {
		job.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
	}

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

	if timeout := testCfg.timeout(); timeout > 0 {
		pod.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
	}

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
