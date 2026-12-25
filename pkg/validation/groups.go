package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go

import (
	"context"
	"fmt"
	"sort"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// groupNameSuffix separates the tests and the index in the name of a test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupNameSuffix
const groupNameSuffix = "-group-"

// buildInitialTestGroups builds a group for each test on each target, and fails the tests that cannot run or each test.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildInitialTestGroups
func buildInitialTestGroups(
	validationRequest *incidentv1alpha1.ValidationRequest,
	tests *Tests,
	existingNodes map[string]bool,
	requestFailure string,
) (groups []incidentv1alpha1.TestGroupStatus, failedGroupsPresent bool, skippedTests []string) {
	nodeNames := make([]string, 0, len(existingNodes))
	for nodeName := range existingNodes {
		nodeNames = append(nodeNames, nodeName)
	}

	sort.Strings(nodeNames)

	now := metav1.Now()

	for _, testName := range validationRequest.Spec.Tests {
		testGroups, skipped := initialTestGroupsOfTest(validationRequest, tests, testName, nodeNames, requestFailure, now)
		if skipped {
			skippedTests = append(skippedTests, testName)
		}

		for i := range testGroups {
			testGroups[i].Name = groupName(testName, i+1)

			if testGroups[i].Phase == incidentv1alpha1.ValidationPhaseFailed {
				failedGroupsPresent = true
			}
		}

		groups = append(groups, testGroups...)
	}

	return groups, failedGroupsPresent, skippedTests
}

// initialTestGroupsOfTest builds the groups of testName, and reports true when its BatchFailurePolicy skips its nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildInitialTestGroups
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: addTestToGroups
func initialTestGroupsOfTest(
	validationRequest *incidentv1alpha1.ValidationRequest,
	tests *Tests,
	testName string,
	nodeNames []string,
	requestFailure string,
	now metav1.Time,
) ([]incidentv1alpha1.TestGroupStatus, bool) {
	currentValidationTest, failure := tests.get(testName)
	if requestFailure != "" {
		failure = requestFailure
	}

	var testGroups []incidentv1alpha1.TestGroupStatus

	switch {
	case failure != "":
		for _, nodeName := range nodeNames {
			failedGroup := failedInitialTestGroup(validationRequest, testName, nodeName, []string{nodeName}, failure)
			testGroups = append(testGroups, failedGroup)
		}

		return append(testGroups, failedNodeGroupTestGroups(validationRequest, testName, failure)...), false
	case len(nodeNames) == 0:
	case len(nodeNames) < int(currentValidationTest.spec.MinimumNodesPerBatch):
		if currentValidationTest.spec.BatchFailurePolicy == incidentv1alpha1.BatchFailurePolicyIgnore {
			return failedNodeGroupTestGroups(validationRequest, testName, nodeGroupsUnsupported), true
		}

		testGroups = append(testGroups, batchMinimumNotMetForInitialTestGroup(
			validationRequest,
			testName,
			currentValidationTest.spec,
			nodeNames,
			now,
		))
	case currentValidationTest.spec.SupportsBatchingNodes:
		testGroups = append(testGroups, incidentv1alpha1.TestGroupStatus{
			Tests: []string{testName},
			Nodes: nodeNames,
			Phase: incidentv1alpha1.ValidationPhasePending,
		})
	default:
		for _, nodeName := range nodeNames {
			testGroups = append(testGroups, incidentv1alpha1.TestGroupStatus{
				Target: nodeName,
				Tests:  []string{testName},
				Nodes:  []string{nodeName},
				Phase:  incidentv1alpha1.ValidationPhasePending,
			})
		}
	}

	return append(testGroups, failedNodeGroupTestGroups(validationRequest, testName, nodeGroupsUnsupported)...), false
}

// failedNodeGroupTestGroups returns a failed test group of testName for each node group, with message as its result.
func failedNodeGroupTestGroups(
	validationRequest *incidentv1alpha1.ValidationRequest,
	testName string,
	message string,
) []incidentv1alpha1.TestGroupStatus {
	var testGroups []incidentv1alpha1.TestGroupStatus

	for _, target := range nodeGroupTargets(validationRequest) {
		testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, target, nil, message))
	}

	return testGroups
}

// nodeGroupsUnsupported is the message of the result of a test on a node group.
const nodeGroupsUnsupported = "the validation controller tests only nodes yet, not node groups"

// nodeGroupTargets returns the node groups that the request targets, each as the label of its nodes.
func nodeGroupTargets(validationRequest *incidentv1alpha1.ValidationRequest) []string {
	var nodeGroups []string

	for _, target := range validationRequest.Spec.Targets {
		if target.Selector != nil {
			nodeGroups = append(nodeGroups, target.Selector.Match)
		}
	}

	return nodeGroups
}

// failedInitialTestGroup returns a failed test group of testName on target and nodes, with message as its result.
func failedInitialTestGroup(
	validationRequest *incidentv1alpha1.ValidationRequest,
	testName string,
	target string,
	nodeNames []string,
	message string,
) incidentv1alpha1.TestGroupStatus {
	group := incidentv1alpha1.TestGroupStatus{
		Target: target,
		Tests:  []string{testName},
		Nodes:  nodeNames,
		Phase:  incidentv1alpha1.ValidationPhaseFailed,
	}

	recordResults(validationRequest, &group, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeUnknown,
		message: message,
	})

	return group
}

// batchMinimumNotMetForInitialTestGroup returns one failed test group of testName on all nodes, with a failed attempt.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: batchMinimumNotMetForInitialTestGroup
func batchMinimumNotMetForInitialTestGroup(
	validationRequest *incidentv1alpha1.ValidationRequest,
	testName string,
	testSpec incidentv1alpha1.ValidationTestSpec,
	nodeNames []string,
	now metav1.Time,
) incidentv1alpha1.TestGroupStatus {
	group := incidentv1alpha1.TestGroupStatus{
		Tests: []string{testName},
		Nodes: nodeNames,
		Phase: incidentv1alpha1.ValidationPhaseFailed,
		Attempts: []incidentv1alpha1.AttemptStatus{{
			Phase:         incidentv1alpha1.ValidationPhaseFailed,
			FailureReason: incidentv1alpha1.ValidationFailureBatchMinimumNotMet,
			EndTime:       &now,
		}},
	}

	recordResults(validationRequest, &group, testReport{
		outcome: incidentv1alpha1.ValidationOutcomeUnknown,
		message: fmt.Sprintf(
			"the test needs %d nodes in a run, and the request has %d",
			testSpec.MinimumNodesPerBatch,
			len(nodeNames),
		),
	})

	return group
}

// buildSkippedStatus adds nodes and tests to the skipped status, and returns it.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildSkippedStatus
func buildSkippedStatus(
	existing *incidentv1alpha1.SkippedStatus,
	nodeNames []string,
	tests []string,
) *incidentv1alpha1.SkippedStatus {
	skipped := appendSkipped(existing, nodeNames, false)
	return appendSkipped(skipped, tests, true)
}

// newTestGroupPhaseAfterAttempt returns Pending while a failed test group has retries, and Failed after the last.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: newTestGroupPhaseAfterAttempt
func newTestGroupPhaseAfterAttempt(numAttempts, maxRetries int) incidentv1alpha1.ValidationPhase {
	if numAttempts <= maxRetries {
		return incidentv1alpha1.ValidationPhasePending
	}

	return incidentv1alpha1.ValidationPhaseFailed
}

// removeDeletedNodesFromTestGroup drops the deleted nodes of group, checks the batch minimum, and returns its phase.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: removeDeletedNodesFromTestGroup
func removeDeletedNodesFromTestGroup(
	ctx context.Context,
	validationRequest *incidentv1alpha1.ValidationRequest,
	group *incidentv1alpha1.TestGroupStatus,
	deletedNodes []string,
	tests *Tests,
) incidentv1alpha1.ValidationPhase {
	remainingNodes := removeFromSlice(group.Nodes, deletedNodes)
	skipped := appendSkipped(validationRequest.Status.Skipped, deletedNodes, false)

	var remainingTests []string

	retries := 0
	batchFailed := false

	for _, testName := range group.Tests {
		validationTest, _ := tests.get(testName)

		switch {
		case validationTest == nil:
			batchFailed = true
		case len(remainingNodes) >= int(validationTest.spec.MinimumNodesPerBatch):
			remainingTests = append(remainingTests, testName)
			retries = int(validationTest.spec.Retries)
		case validationTest.spec.BatchFailurePolicy == incidentv1alpha1.BatchFailurePolicyFail:
			batchFailed = true
		default:
			logger := klog.FromContext(ctx)
			logger.Info("Skipping test: node deletion dropped the group below its batch minimum",
				"testGroup", group.Name,
				"test", testName)

			skipped = appendSkipped(skipped, []string{testName}, true)
		}

		if batchFailed {
			break
		}
	}

	var nextPhase incidentv1alpha1.ValidationPhase

	switch {
	case batchFailed:
		remainingTests = group.Tests
		nextPhase = incidentv1alpha1.ValidationPhaseFailed
	case len(remainingTests) == 0:
		nextPhase = incidentv1alpha1.ValidationPhaseSucceeded
	default:
		nextPhase = newTestGroupPhaseAfterAttempt(len(group.Attempts), retries)
	}

	group.Nodes = remainingNodes
	group.Phase = nextPhase
	group.Tests = remainingTests
	validationRequest.Status.Skipped = skipped

	return nextPhase
}

// allNodesSkipped reports whether the request skipped each node that it targets, and has no node group target.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: allNodesSkipped
func allNodesSkipped(validationRequest *incidentv1alpha1.ValidationRequest) bool {
	hasNodeGroupTarget := len(nodeGroupTargets(validationRequest)) > 0
	noSkippedNode := validationRequest.Status.Skipped == nil

	if hasNodeGroupTarget || noSkippedNode {
		return false
	}

	skipped := make(map[string]bool, len(validationRequest.Status.Skipped.Nodes))
	for _, nodeName := range validationRequest.Status.Skipped.Nodes {
		skipped[nodeName] = true
	}

	for _, nodeName := range validationRequest.TargetNodeNames() {
		if !skipped[nodeName] {
			return false
		}
	}

	return true
}

// appendSkipped adds the new items to the skipped tests or the skipped nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: appendSkipped
func appendSkipped(
	skipped *incidentv1alpha1.SkippedStatus,
	items []string,
	isTests bool,
) *incidentv1alpha1.SkippedStatus {
	if len(items) == 0 {
		return skipped
	}

	if skipped == nil {
		skipped = &incidentv1alpha1.SkippedStatus{}
	}

	existing := skipped.Nodes
	if isTests {
		existing = skipped.Tests
	}

	seen := make(map[string]bool, len(existing))
	for _, item := range existing {
		seen[item] = true
	}

	for _, item := range items {
		if !seen[item] {
			existing = append(existing, item)
			seen[item] = true
		}
	}

	if isTests {
		skipped.Tests = existing
	} else {
		skipped.Nodes = existing
	}

	return skipped
}

// removeFromSlice returns items without the items of toRemove.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: removeFromSlice
func removeFromSlice(items, toRemove []string) []string {
	remove := make(map[string]bool, len(toRemove))
	for _, item := range toRemove {
		remove[item] = true
	}

	var result []string

	for _, item := range items {
		if !remove[item] {
			result = append(result, item)
		}
	}

	return result
}

// groupName returns the name of a test group of one test: the test, the suffix and the index.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupName
func groupName(test string, index int) string {
	return fmt.Sprintf("%s%s%d", test, groupNameSuffix, index)
}
