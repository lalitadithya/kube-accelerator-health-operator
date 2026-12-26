package validation

import (
	"context"
	"fmt"
	"strings"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// maxMessageLength is the most bytes of the message of a result, so that the results of many targets fit in a request.
const maxMessageLength = 1024

// testReport is the result of an attempt: its outcome, and the message of the outcome.
type testReport struct {
	// outcome is the outcome of the attempt.
	outcome incidentv1alpha1.ValidationOutcome
	// message is the message of the outcome.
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
				Target:  target,
				Test:    testName,
				Outcome: report.outcome,
				Message: report.message,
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

// jobReport reads the outcome of a finished Job from its Complete or Failed condition, and reports false while it runs.
func jobReport(testObject *unstructured.Unstructured) (bool, testReport, error) {
	job := &batchv1.Job{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, job)
	if err != nil {
		return false, testReport{}, fmt.Errorf("failed to decode the Job %s: %w", testObject.GetName(), err)
	}

	finished, condition := jobFinished(job)
	if !finished {
		return false, testReport{}, nil
	}

	if condition.Type == batchv1.JobComplete {
		return true, testReport{outcome: incidentv1alpha1.ValidationOutcomePassed}, nil
	}

	return true, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeFailed,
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

// podObjectReport reads the outcome of a Pod test from the phase of the Pod. It reports false while the Pod runs.
func podObjectReport(testObject *unstructured.Unstructured) (bool, testReport, error) {
	pod := &corev1.Pod{}

	err := runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, pod)
	if err != nil {
		return false, testReport{}, fmt.Errorf("failed to decode the Pod %s: %w", testObject.GetName(), err)
	}

	switch pod.Status.Phase {
	case corev1.PodSucceeded:
		return true, testReport{outcome: incidentv1alpha1.ValidationOutcomePassed}, nil
	case corev1.PodFailed:
		message := "the Pod failed"
		if pod.Status.Reason != "" {
			message = truncateMessage(fmt.Sprintf("%s: %s", pod.Status.Reason, pod.Status.Message))
		}

		return true, testReport{outcome: incidentv1alpha1.ValidationOutcomeFailed, message: message}, nil
	case corev1.PodPending, corev1.PodRunning, corev1.PodUnknown:
	}

	return false, testReport{}, nil
}

// applyPassIf fails a passed run whose status does not match the passIf expression, or makes it Unknown on an error.
func applyPassIf(ctx context.Context, validationTest *test, status map[string]any, report testReport) testReport {
	passed, err := validationTest.passIf.Evaluate(ctx, status)

	switch {
	case err != nil:
		report.outcome = incidentv1alpha1.ValidationOutcomeUnknown
		report.message = truncateMessage(fmt.Sprintf("passIf: %v", err))
	case !passed:
		report.outcome = incidentv1alpha1.ValidationOutcomeFailed
		report.message = "the status does not match passIf"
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
