package testobject

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go

import (
	"fmt"
	"hash/fnv"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

// RenderJob returns the Job of the template of a test, which runs once on node, with no retry and no TTL.
func RenderJob(
	validationTest *validationtests.Test,
	nodeName string,
	priorityClassName string,
) (*unstructured.Unstructured, error) {
	job := &batchv1.Job{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(validationTest.Template.Object, job)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the Job: %w", err)
	}

	job.Labels = WithLabel(job.Labels)
	job.Spec.Template.Labels = WithLabel(job.Spec.Template.Labels)
	job.Spec.ActiveDeadlineSeconds = deadlineSeconds(validationTest.Spec.Timeout.Duration)
	job.Spec.BackoffLimit = ptr.To[int32](0)
	job.Spec.TTLSecondsAfterFinished = nil
	renderPodSpec(&job.Spec.Template.Spec, nodeName, priorityClassName)

	object, err := runtime.DefaultUnstructuredConverter.ToUnstructured(job)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the Job: %w", err)
	}

	return &unstructured.Unstructured{Object: object}, nil
}

// deadlineSeconds returns timeout in whole seconds, rounded up, so that a run gets at least the time of its timeout.
func deadlineSeconds(timeout time.Duration) *int64 {
	return ptr.To(int64((timeout + time.Second - 1) / time.Second))
}

// WithLabel returns labels with the label of a test object: the cache selects it, and the drain skips a test pod.
func WithLabel(labels map[string]string) map[string]string {
	if labels == nil {
		labels = map[string]string{}
	}

	labels[incidentv1alpha1.ValidationTestLabel] = incidentv1alpha1.ValidationTestLabelValue

	return labels
}

// renderPodSpec binds the pod of a test Job to node for one run, and sets its tolerations and its priority class.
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

// AttemptObjectName returns the name of the test object of an attempt, a DNS-1123 label: <request>-<group>-<attempt>.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider.go: attemptObjectName
func AttemptObjectName(validationRequestName, testGroupName string, attemptNumber int) string {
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
