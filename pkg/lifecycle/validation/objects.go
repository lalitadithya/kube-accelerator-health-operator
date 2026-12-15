package validation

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
)

// createTestGroupObject creates the resource of an attempt of group, from the template of its test. The request
// controls the resource, so the garbage collector deletes the resource with the request, and a change of the resource
// queues the request. A resource with the name that the request controls counts as created: a pass after a failed
// status write finds it.
func (r *Reconciler) createTestGroupObject(ctx context.Context, vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, testCfg *test, objectName string) error {
	u, err := r.renderTestGroupObject(vr, group, testCfg, objectName)
	if err != nil {
		return err
	}

	// The reference does not block the deletion of the request, so the controller needs no write of its finalizers.
	if err := ctrl.SetControllerReference(vr, u, r.Scheme, controllerutil.WithBlockOwnerDeletion(false)); err != nil {
		return fmt.Errorf("set owner reference: %w", err)
	}

	err = r.Create(ctx, u)
	if err == nil {
		return nil
	}

	if !apierrors.IsAlreadyExists(err) {
		return fmt.Errorf("create %s %q: %w", testCfg.gvk.Kind, objectName, err)
	}

	// A request that was deleted and created again with the same name can find a resource of the old request that the
	// garbage collector has not deleted yet. Its state is not the state of this attempt.
	existing := &unstructured.Unstructured{}
	existing.SetGroupVersionKind(testCfg.gvk)

	if err := r.APIReader.Get(ctx, client.ObjectKeyFromObject(u), existing); err != nil {
		return fmt.Errorf("get existing %s %q: %w", testCfg.gvk.Kind, objectName, err)
	}

	if !metav1.IsControlledBy(existing, vr) {
		return fmt.Errorf("%s %q exists and belongs to another ValidationRequest", testCfg.gvk.Kind, objectName)
	}

	return nil
}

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

// checkTestGroupObjectStatus reads the state of the resource of an attempt. A resource that finished gives the report
// of the attempt: its outcome, and what the test reported. A resource that does not exist fails the attempt, with the
// outcome Unknown.
func (r *Reconciler) checkTestGroupObjectStatus(ctx context.Context, testCfg *test,
	objectName string) (succeeded bool, failed bool, report testReport, err error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(testCfg.gvk)

	// This is the only place we do a consistent read to avoid a race condition between reconciling the ValidationRequest
	// after updating its status with the newly created test resource and checking the status of this resource.
	// Specifically, there could be a race condition where our local cache does not have the newly created test
	// resource which we would interpret as the resource being deleted. Alternative options would be to treat a not
	// found error as retryable within a timeout or by polling that the object exists immediately after creation in the
	// same reconcile loop.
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
	default:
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

// runnerReport reads the outcome of a run from the conditions of the custom resource of a test runner, as the
// lifecycle-manager of NVSentinel reads the successful and the failed condition of a test provider.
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

/*
renderTestGroupObject builds the resource of an attempt from the template of the test of group. The core runs a Job
or a Pod as the default Job template of the lifecycle-manager of NVSentinel does:
  - nodeName is the node of the group, so the scheduler does not place the pod, and NoSchedule taints, such as the
    cordon of a node that waits for its validation, do not block it.
  - The pod tolerates every NoExecute taint. A NoExecute taint that the pod does not tolerate makes the kubelet reject
    or evict it.
  - activeDeadlineSeconds is the timeout of the test, so the pod stops when the controller does not run.
  - The pod and the Job run once (restartPolicy Never, backoffLimit 0): the retries of the test are the attempts.
  - The priorityClassName of the request goes to the pod, for example a low one for a periodic run.

The template of a test runner gets the nodes of the group at nodesPath. The controller of the runner does the rest.
The core sets the name and the namespace of the resource in every case.
*/
func (r *Reconciler) renderTestGroupObject(vr *v1alpha1.ValidationRequest,
	group *v1alpha1.TestGroupStatus, testCfg *test, objectName string) (*unstructured.Unstructured, error) {
	u := testCfg.template.DeepCopy()

	switch testCfg.kind {
	case kindJob:
		job := &batchv1.Job{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, job); err != nil {
			return nil, fmt.Errorf("read the Job of test %s: %w", testCfg.name, err)
		}

		if timeout := testCfg.timeout(); timeout > 0 {
			job.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
		}

		job.Spec.BackoffLimit = ptr.To[int32](0)
		// The controller deletes the Job after it records the result. A Job that deletes itself before then fails
		// the attempt.
		job.Spec.TTLSecondsAfterFinished = nil
		renderPodSpec(&job.Spec.Template.Spec, group.Nodes[0], vr.Spec.PriorityClassName)

		object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
		if err != nil {
			return nil, fmt.Errorf("write the Job of test %s: %w", testCfg.name, err)
		}

		u.Object = object
	case kindPod:
		pod := &corev1.Pod{}
		if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pod); err != nil {
			return nil, fmt.Errorf("read the Pod of test %s: %w", testCfg.name, err)
		}

		if timeout := testCfg.timeout(); timeout > 0 {
			pod.Spec.ActiveDeadlineSeconds = ptr.To(int64(timeout.Seconds()))
		}

		renderPodSpec(&pod.Spec, group.Nodes[0], vr.Spec.PriorityClassName)

		object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(pod)
		if err != nil {
			return nil, fmt.Errorf("write the Pod of test %s: %w", testCfg.name, err)
		}

		u.Object = object
	default:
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

// renderPodSpec sets the node, the tolerations, the restart policy and the priority class of a test pod.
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

/*
attemptObjectName builds a valid K8s object name that adheres to DNS1123. This function ensures uniqueness of
TestGroup object names within the same ValidationRequest as well as across ValidationRequests. In general, object
names will follow this format: <validationRequestName>-<testGroupName>-<attemptNumber>

Recall that the TestGroup name is constructed from the list of tests covered by the group along with an index.
If the resulting name exceeds the DNS1123 label limit, we will use it to generate an 8 character hash and include
that within the attemptObjectName while trimming the original name to meet our limit.

1. No hash needed
Input: tests: ["dcgm-level4"], vrName: "vr-8f3a2b", attempt 1
groupName   = dcgm-level4-group-1
attemptName = vr-8f3a2b-dcgm-level4-group-1-1

2. Hash required
Input: tests: ["multi-node-nccl-all-reduce-benchmark"], vrName: "validation-of-new-nodes-8f3a2b", attempt 1
groupName   = multi-node-nccl-all-reduce-benchmark-group-2
attemptName = validation-of-new-nodes-8f3a2b-multi-node-nccl-all-r-b1626722-1
*/
func attemptObjectName(vrName, grpName string, attemptNumber int) string {
	attemptSuffix := fmt.Sprintf("-%d", attemptNumber)
	baseObjectName := fmt.Sprintf("%s-%s", vrName, grpName)
	maxBaseObjectName := validation.DNS1123LabelMaxLength - len(attemptSuffix)

	return hashTruncate(baseObjectName, maxBaseObjectName) + attemptSuffix
}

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
