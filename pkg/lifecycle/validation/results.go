package validation

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The exit codes of a test container.
const (
	exitCodePassed  = 0
	exitCodeUnknown = 2
)

// maxMetrics is the most metrics of a result, as the API allows.
const maxMetrics = 32

// maxMessageLength is the maximum length of the message of a result, in bytes. It keeps the results of many targets
// small enough for the request.
const maxMessageLength = 1024

// testReport is the result of an attempt: its outcome, and what the test reported.
type testReport struct {
	outcome   v1alpha1.ValidationOutcome
	errorCode string
	metrics   map[string]string
	message   string
}

// recordResults sets report as the result of each test of group on the target of group. It replaces an earlier result
// of the same test on the same target.
func recordResults(validationRequest *v1alpha1.ValidationRequest, group *v1alpha1.TestGroupStatus, report testReport) {
	for _, testName := range group.Tests {
		result := v1alpha1.ValidationResult{
			Target:    group.Target,
			Test:      testName,
			Outcome:   report.outcome,
			ErrorCode: report.errorCode,
			Metrics:   report.metrics,
			Message:   report.message,
		}

		i := slices.IndexFunc(validationRequest.Status.Results, func(r v1alpha1.ValidationResult) bool {
			return r.Target == result.Target && r.Test == result.Test
		})
		if i < 0 {
			validationRequest.Status.Results = append(validationRequest.Status.Results, result)
		} else {
			validationRequest.Status.Results[i] = result
		}
	}
}

// jobReport reads the outcome of a Job that finished from its pod: the exit codes and the termination message of the
// test containers. It reports false while the Job runs.
func (r *Reconciler) jobReport(ctx context.Context, u *unstructured.Unstructured) (bool, testReport, error) {
	job := &batchv1.Job{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, job); err != nil {
		return false, testReport{}, fmt.Errorf("read Job %q: %w", u.GetName(), err)
	}

	finished, condition := jobFinished(job)
	if !finished {
		return false, testReport{}, nil
	}

	// Read the pods of the Job from the API server: the cache can lag the Job.
	pods := &corev1.PodList{}
	if err := r.APIReader.List(ctx, pods, client.InNamespace(job.Namespace),
		client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)}); err != nil {
		return false, testReport{}, fmt.Errorf("list the pods of Job %q: %w", job.Name, err)
	}

	// The Job runs one pod, unless someone deleted a pod before it finished. The last pod ran the test.
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int {
		return a.CreationTimestamp.Compare(b.CreationTimestamp.Time)
	})

	if len(pods.Items) > 0 {
		if report, ok := podReport(&pods.Items[len(pods.Items)-1]); ok {
			return true, report, nil
		}
	}

	// No test container of the Job exited, for example because someone deleted the pod.
	if condition.Type == batchv1.JobComplete {
		return true, testReport{outcome: v1alpha1.ValidationOutcomePassed}, nil
	}

	return true, testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: truncateMessage(
		fmt.Sprintf("%s: %s", condition.Reason, condition.Message))}, nil
}

// jobFinished reports whether the Job finished, with the condition that says so: Complete or Failed.
func jobFinished(job *batchv1.Job) (bool, batchv1.JobCondition) {
	for _, condition := range job.Status.Conditions {
		if (condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed) &&
			condition.Status == corev1.ConditionTrue {
			return true, condition
		}
	}

	return false, batchv1.JobCondition{}
}

// podObjectReport reads the outcome of a Pod test from the Pod. It reports false while the Pod runs.
func podObjectReport(u *unstructured.Unstructured) (bool, testReport, error) {
	pod := &corev1.Pod{}
	if err := runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pod); err != nil {
		return false, testReport{}, fmt.Errorf("read Pod %q: %w", u.GetName(), err)
	}

	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		return false, testReport{}, nil
	}

	if report, ok := podReport(pod); ok {
		return true, report, nil
	}

	// The Pod failed before a test container exited, for example because the kubelet rejected it.
	return true, testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: truncateMessage(
		fmt.Sprintf("%s: %s", pod.Status.Reason, pod.Status.Message))}, nil
}

// podReport reads the outcome of a test pod from its test containers, as the design document defines it. A test
// container exits 0 when the test passes, 2 when it cannot tell, and with any other code when the test fails. The
// termination message of the container that decides is the result (see [parseTerminationMessage]). It reports false
// when no test container exited.
func podReport(pod *corev1.Pod) (testReport, bool) {
	deciding := decidingContainer(pod)
	if deciding == nil {
		return testReport{}, false
	}

	report := parseTerminationMessage(deciding.Message)

	switch deciding.ExitCode {
	case exitCodePassed:
		report.outcome = v1alpha1.ValidationOutcomePassed
	case exitCodeUnknown:
		report.outcome = v1alpha1.ValidationOutcomeUnknown
	default:
		report.outcome = v1alpha1.ValidationOutcomeFailed
	}

	if report.message == "" && deciding.ExitCode != exitCodePassed {
		report.message = fmt.Sprintf("the test container exited with code %d (%s)", deciding.ExitCode,
			deciding.Reason)
	}

	return report, true
}

// decidingContainer returns the state of the container that decides the outcome of a test pod, or nil when no
// container exited. The first container, in the order of the pod, that does not exit 0 decides. When all exit 0, the
// first container decides.
func decidingContainer(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	statuses := make(map[string]corev1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for _, status := range pod.Status.ContainerStatuses {
		statuses[status.Name] = status
	}

	var deciding *corev1.ContainerStateTerminated

	for _, container := range pod.Spec.Containers {
		terminated := statuses[container.Name].State.Terminated
		if terminated == nil {
			continue
		}

		if deciding == nil || terminated.ExitCode != exitCodePassed {
			deciding = terminated
		}

		if terminated.ExitCode != exitCodePassed {
			break
		}
	}

	return deciding
}

// parseTerminationMessage reads the result that a test container wrote to its termination message: JSON with an
// errorCode, metrics and a message. A metric can be a string or a number. A termination message that is not such JSON
// is the message of the result.
func parseTerminationMessage(message string) testReport {
	message = strings.TrimSpace(message)
	if message == "" {
		return testReport{}
	}

	var result struct {
		ErrorCode string         `json:"errorCode"`
		Metrics   map[string]any `json:"metrics"`
		Message   string         `json:"message"`
	}

	decoder := json.NewDecoder(strings.NewReader(message))
	decoder.UseNumber()

	if err := decoder.Decode(&result); err != nil {
		return testReport{message: truncateMessage(message)}
	}

	report := testReport{errorCode: result.ErrorCode, message: truncateMessage(result.Message)}

	names := make([]string, 0, len(result.Metrics))
	for name := range result.Metrics {
		names = append(names, name)
	}

	slices.Sort(names)

	for _, name := range names[:min(len(names), maxMetrics)] {
		if report.metrics == nil {
			report.metrics = map[string]string{}
		}

		switch value := result.Metrics[name].(type) {
		case string:
			report.metrics[name] = value
		case json.Number:
			report.metrics[name] = value.String()
		default:
			encoded, _ := json.Marshal(value)
			report.metrics[name] = string(encoded)
		}
	}

	return report
}

// applyPassIf applies the passIf expression of the test to a report that passed: the test passes only when the
// expression is true. An expression that fails, for example because the test wrote no result, gives the outcome
// Unknown.
func applyPassIf(testCfg *test, report testReport) testReport {
	if testCfg.passIf == nil || report.outcome != v1alpha1.ValidationOutcomePassed {
		return report
	}

	metrics := make(map[string]any, len(report.metrics))
	for name, value := range report.metrics {
		metrics[name] = value
	}

	passed, err := testCfg.passIf.Evaluate(map[string]any{
		"errorCode": report.errorCode,
		"metrics":   metrics,
		"message":   report.message,
	})

	switch {
	case err != nil:
		report.outcome = v1alpha1.ValidationOutcomeUnknown
		report.message = truncateMessage(fmt.Sprintf("passIf: %v", err))
	case !passed:
		report.outcome = v1alpha1.ValidationOutcomeFailed

		if report.message == "" {
			report.message = "the result does not match passIf"
		}
	}

	return report
}

// truncateMessage bounds message to maxMessageLength bytes, at a character boundary.
func truncateMessage(message string) string {
	if len(message) <= maxMessageLength {
		return message
	}

	return strings.ToValidUTF8(message[:maxMessageLength], "")
}
