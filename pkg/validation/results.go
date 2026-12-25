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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The exit codes of a test container.
const (
	// exitCodePassed is the exit code of a test that passed.
	exitCodePassed = 0
	// exitCodeUnknown is the exit code of a test that cannot tell.
	exitCodeUnknown = 2
)

// maxMetrics is the most metrics of a result, as the API allows.
const maxMetrics = 32

// maxMessageLength is the most bytes of the message of a result, so that the results of many targets fit in a request.
const maxMessageLength = 1024

// testReport is the result of an attempt: its outcome, and what the test reported.
type testReport struct {
	// outcome is the outcome of the attempt.
	outcome incidentv1alpha1.ValidationOutcome
	// errorCode is the error code that the test reported.
	errorCode string
	// metrics are the metrics that the test reported.
	metrics map[string]string
	// message is the message that the test reported.
	message string
}

// recordResults sets report as the result of each test of group on its target, or on each node when it has no target.
func recordResults(
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
	report testReport,
) {
	targets := group.Nodes
	if group.Target != "" {
		targets = []string{group.Target}
	}

	for _, testName := range group.Tests {
		for _, target := range targets {
			setResult(validationRequest, incidentv1alpha1.ValidationResult{
				Target:    target,
				Test:      testName,
				Outcome:   report.outcome,
				ErrorCode: report.errorCode,
				Metrics:   report.metrics,
				Message:   report.message,
			})
		}
	}
}

// setResult replaces the result of the same target and test with result, or adds result.
func setResult(validationRequest *incidentv1alpha1.ValidationRequest, result incidentv1alpha1.ValidationResult) {
	for i := range validationRequest.Status.Results {
		existing := &validationRequest.Status.Results[i]
		if existing.Target == result.Target && existing.Test == result.Test {
			*existing = result

			return
		}
	}

	validationRequest.Status.Results = append(validationRequest.Status.Results, result)
}

// jobReport reads the outcome of a finished Job from its last pod, and reports false while the Job runs.
func (r *Reconciler) jobReport(ctx context.Context, testObject *unstructured.Unstructured) (bool, testReport, error) {
	job := &batchv1.Job{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, job)
	if err != nil {
		return false, testReport{}, fmt.Errorf("failed to decode the Job %s: %w", testObject.GetName(), err)
	}

	finished, condition := jobFinished(job)
	if !finished {
		return false, testReport{}, nil
	}

	pods := &corev1.PodList{}
	jobPods := client.MatchingLabels{batchv1.ControllerUidLabel: string(job.UID)}

	if err := r.APIReader.List(ctx, pods, client.InNamespace(job.Namespace), jobPods); err != nil {
		return false, testReport{}, fmt.Errorf("failed to list the pods of the Job %s: %w", job.Name, err)
	}

	slices.SortFunc(pods.Items, func(pod, otherPod corev1.Pod) int {
		return pod.CreationTimestamp.Compare(otherPod.CreationTimestamp.Time)
	})

	if len(pods.Items) > 0 {
		if report, ok := podReport(&pods.Items[len(pods.Items)-1]); ok {
			return true, report, nil
		}
	}

	if condition.Type == batchv1.JobComplete {
		return true, testReport{outcome: incidentv1alpha1.ValidationOutcomePassed}, nil
	}

	return true, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeUnknown,
		message: truncateMessage(fmt.Sprintf("%s: %s", condition.Reason, condition.Message)),
	}, nil
}

// jobFinished reports whether the Job finished, with the condition that says so: Complete or Failed.
func jobFinished(job *batchv1.Job) (bool, batchv1.JobCondition) {
	for _, condition := range job.Status.Conditions {
		isFinishType := condition.Type == batchv1.JobComplete || condition.Type == batchv1.JobFailed
		if isFinishType && condition.Status == corev1.ConditionTrue {
			return true, condition
		}
	}

	return false, batchv1.JobCondition{}
}

// podObjectReport reads the outcome of a Pod test from the Pod. It reports false while the Pod runs.
func podObjectReport(testObject *unstructured.Unstructured) (bool, testReport, error) {
	pod := &corev1.Pod{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, pod)
	if err != nil {
		return false, testReport{}, fmt.Errorf("failed to decode the Pod %s: %w", testObject.GetName(), err)
	}

	if pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed {
		return false, testReport{}, nil
	}

	if report, ok := podReport(pod); ok {
		return true, report, nil
	}

	return true, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeUnknown,
		message: truncateMessage(fmt.Sprintf("%s: %s", pod.Status.Reason, pod.Status.Message)),
	}, nil
}

// podReport reads the outcome of a test pod from the exit code and the termination message of decidingContainer.
func podReport(pod *corev1.Pod) (testReport, bool) {
	deciding := decidingContainer(pod)
	if deciding == nil {
		return testReport{}, false
	}

	report := parseTerminationMessage(deciding.Message)

	switch deciding.ExitCode {
	case exitCodePassed:
		report.outcome = incidentv1alpha1.ValidationOutcomePassed
	case exitCodeUnknown:
		report.outcome = incidentv1alpha1.ValidationOutcomeUnknown
	default:
		report.outcome = incidentv1alpha1.ValidationOutcomeFailed
	}

	if report.message == "" && deciding.ExitCode != exitCodePassed {
		report.message = fmt.Sprintf("the test container exited with code %d (%s)", deciding.ExitCode, deciding.Reason)
	}

	return report, true
}

// decidingContainer returns the first container that did not exit 0, or else the first, or nil when none exited.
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

// parseTerminationMessage reads a result as JSON with an errorCode, metrics and a message, or else as a message.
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

// applyPassIf fails a passed report when the passIf expression of the test is false, or makes it Unknown on an error.
func applyPassIf(ctx context.Context, validationTest *test, report testReport) testReport {
	noPassIf := validationTest.passIf == nil
	notPassed := report.outcome != incidentv1alpha1.ValidationOutcomePassed

	if noPassIf || notPassed {
		return report
	}

	metrics := make(map[string]any, len(report.metrics))
	for name, value := range report.metrics {
		metrics[name] = value
	}

	passed, err := validationTest.passIf.Evaluate(ctx, map[string]any{
		"errorCode": report.errorCode,
		"metrics":   metrics,
		"message":   report.message,
	})

	switch {
	case err != nil:
		report.outcome = incidentv1alpha1.ValidationOutcomeUnknown
		report.message = truncateMessage(fmt.Sprintf("passIf: %v", err))
	case !passed:
		report.outcome = incidentv1alpha1.ValidationOutcomeFailed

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
