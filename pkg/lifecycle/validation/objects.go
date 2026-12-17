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
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
)

// createTestGroupObject creates the test resource of an attempt of group from the template of its test. The create is
// a server-side apply of the field manager of the controller. The request controls the test resource: the garbage
// collector deletes it with the request, and its changes queue the request. A pass after a failed status write adopts
// the test resource that has the same name.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.createTestGroupObject
func (r *Reconciler) createTestGroupObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, testCfg *test, objectName string) error {
	u, err := r.renderTestGroupObject(vr, group, testCfg, objectName)
	if err != nil {
		return err
	}

	// blockOwnerDeletion is false, so the controller needs no permission to update the finalizers of the request.
	if err := ctrl.SetControllerReference(vr, u, r.Scheme, controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return fmt.Errorf("set owner reference: %w", err)
	}

	// A request that someone deleted and created again can find a test resource of the old request. ApplyControlled
	// returns an error for it, because its state is not the state of this attempt.
	if _, err := kubeclient.ApplyControlled(ctx, r.Client, r.APIReader, vr, u, Name); err != nil {
		return err
	}

	return nil
}

// deleteTestGroupObject deletes the test resource of a finished attempt, in the foreground. A deletion is an API
// action, not a change of fields, so it has no server-side apply.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.deleteTestGroupObject
func (r *Reconciler) deleteTestGroupObject(ctx context.Context, testCfg *test, objectName string) error {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)
	u.SetName(objectName)
	u.SetNamespace(r.Namespace)

	deleteOpt := client.PropagationPolicy(metav1.DeletePropagationForeground)
	if err := r.Delete(ctx, u, deleteOpt); client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("delete %s %q: %w", testCfg.gvk.Kind, objectName, err)
	}

	return nil
}

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectDeleted
func (r *Reconciler) checkTestGroupObjectDeleted(ctx context.Context, testCfg *test,
	objectName string) (bool, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)

	if err := r.TestObjects.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		return false, fmt.Errorf("checking %s %q is deleted: %w", testCfg.gvk.Kind, objectName, err)
	}

	return false, nil
}

// checkTestGroupObjectStatus reads the state of the test resource of an attempt. A finished test resource gives the
// report of the attempt: its outcome, and what the test reported. A test resource that does not exist fails the
// attempt with the outcome Unknown.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func (r *Reconciler) checkTestGroupObjectStatus(ctx context.Context, testCfg *test,
	objectName string) (succeeded bool, failed bool, report testReport, err error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)

	// Read the API server, not the cache. The cache can lag a test resource that the last pass created, and that test
	// resource then looks deleted.
	if err := r.APIReader.Get(ctx, types.NamespacedName{Name: objectName, Namespace: r.Namespace}, u); err != nil {
		if apierrors.IsNotFound(err) {
			return false, true, testReport{
				outcome: v1alpha1.ValidationOutcomeUnknown,
				message: fmt.Sprintf("%s %s no longer exists", testCfg.gvk.Kind, objectName),
			}, nil
		}

		return false, false, testReport{}, err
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

	if err != nil || !done {
		return false, false, testReport{}, err
	}

	if testCfg.kind != kindRunner {
		report = applyPassIf(testCfg, report)
	}

	return report.outcome == v1alpha1.ValidationOutcomePassed, report.outcome != v1alpha1.ValidationOutcomePassed,
		report, nil
}

// runnerReport reads the outcome of a run from the success condition or the failure condition of the custom resource
// of a test runner. It reports false while neither condition matches.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.checkTestGroupObjectStatus
func runnerReport(testCfg *test, u *unstructured.Unstructured) (bool, testReport, error) {
	conditions, _, err := unstructured.NestedSlice(u.Object, "status", "conditions")
	if err != nil {
		return false, testReport{}, fmt.Errorf("read status.conditions of %s %q: %w", testCfg.gvk.Kind, u.GetName(), err)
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

// renderTestGroupObject builds the test resource of an attempt from the template of the test of group, with its name
// and namespace. A Job or a Pod gets the changes of the default Job template of the lifecycle-manager. The template of
// a test runner gets the nodes of group at nodesPath, and the controller of the test runner does the rest.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: ValidationRequestReconciler.renderTestGroupObject
func (r *Reconciler) renderTestGroupObject(vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, testCfg *test, objectName string) (*unstructured.Unstructured, error) {
	u := testCfg.template.DeepCopy()

	switch testCfg.kind {
	case kindJob:
		if err := renderJob(u, testCfg, group.Nodes[0], vr.Spec.PriorityClassName); err != nil {
			return nil, err
		}
	case kindPod:
		if err := renderPod(u, testCfg, group.Nodes[0], vr.Spec.PriorityClassName); err != nil {
			return nil, err
		}
	case kindRunner:
		if err := unstructured.SetNestedStringSlice(u.Object, group.Nodes, testCfg.nodesPath...); err != nil {
			return nil, fmt.Errorf("set %s in %s of test %s: %w", testCfg.spec.NodesPath, testCfg.gvk.Kind,
				testCfg.name, err)
		}
	}

	u.SetGroupVersionKind(testCfg.gvk)
	u.SetName(objectName)
	u.SetNamespace(r.Namespace)

	return u, nil
}

// renderJob changes the Job template u of a test so that the Job runs once on node. activeDeadlineSeconds is the
// timeout of the test, so the pod stops also when the controller does not run. The retries of the test are new
// attempts, so backoffLimit is 0.
func renderJob(u *unstructured.Unstructured, testCfg *test, node, priorityClassName string) error {
	job := &batchv1.Job{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, job); err != nil {
		return fmt.Errorf("read the Job of test %s: %w", testCfg.name, err)
	}

	if timeout := testCfg.timeout(); timeout > 0 {
		job.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
	}

	job.Spec.BackoffLimit = ptr.To[int32](0)
	// The controller deletes the Job after it records the result. A Job that deletes itself before then fails the
	// attempt.
	job.Spec.TTLSecondsAfterFinished = nil
	renderPodSpec(&job.Spec.Template.Spec, node, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		return fmt.Errorf("write the Job of test %s: %w", testCfg.name, err)
	}

	u.Object = object

	return nil
}

// renderPod changes the Pod template u of a test so that the pod runs once on node. activeDeadlineSeconds is the
// timeout of the test, so the pod stops also when the controller does not run.
func renderPod(u *unstructured.Unstructured, testCfg *test, node, priorityClassName string) error {
	pod := &corev1.Pod{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pod); err != nil {
		return fmt.Errorf("read the Pod of test %s: %w", testCfg.name, err)
	}

	if timeout := testCfg.timeout(); timeout > 0 {
		pod.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
	}

	renderPodSpec(&pod.Spec, node, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
	if err != nil {
		return fmt.Errorf("write the Pod of test %s: %w", testCfg.name, err)
	}

	u.Object = object

	return nil
}

// renderPodSpec binds a test pod to node with nodeName, so NoSchedule taints, such as the cordon of the node, do not
// block it. The pod tolerates every NoExecute taint, because the kubelet rejects or evicts a pod that does not tolerate
// one. The pod runs once, with the priority class of the request, for example a low one for a periodic run.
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

// attemptObjectName returns the name of the test resource of an attempt: <request>-<test group>-<attempt>. The name
// is unique within a request and across requests, and it is a DNS-1123 label. A name that is too long keeps its start,
// and gets an 8-character hash of the full name:
//
//	vr-8f3a2b-dcgm-level4-group-1-1
//	validation-of-new-nodes-8f3a2b-multi-node-nccl-all-r-b1626722-1
//
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: attemptObjectName
func attemptObjectName(vrName, grpName string, attemptNumber int) string {
	attemptSuffix := fmt.Sprintf("-%d", attemptNumber)
	baseObjectName := fmt.Sprintf("%s-%s", vrName, grpName)
	maxBaseObjectName := validation.DNS1123LabelMaxLength - len(attemptSuffix)

	return hashTruncate(baseObjectName, maxBaseObjectName) + attemptSuffix
}

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: hashTruncate
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: hashTruncateTrimmed
func hashTruncate(base string, maxBase int) string {
	if len(base) <= maxBase {
		return base
	}

	h := fnv.New32a()
	h.Write([]byte(base))
	hash := fmt.Sprintf("%08x", h.Sum32())

	if maxBase <= len(hash) {
		return hash[:maxBase]
	}

	return fmt.Sprintf("%s-%s", base[:maxBase-len(hash)-1], hash)
}
