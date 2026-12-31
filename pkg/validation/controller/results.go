package controller

import (
	"context"
	"fmt"
	"strings"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/validationtests"
)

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

// applyPassIf fails a passed run whose status does not match the passIf expression, or makes it Unknown on an error.
func applyPassIf(
	ctx context.Context,
	validationTest *validationtests.Test,
	status map[string]any,
	report testReport,
) testReport {
	passed, err := validationTest.PassIf.Evaluate(ctx, status)
	if err != nil {
		report.outcome = incidentv1alpha1.ValidationOutcomeUnknown
		report.message = truncateMessage(fmt.Sprintf("passIf: %v", err))

		return report
	}

	if !passed {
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
