package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go

import (
	"context"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// groupNameSuffix separates the tests and the index in the name of a test group.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupNameSuffix
const groupNameSuffix = "-group-"

// nodesPerRun is the number of nodes of a run: the controller runs each test on one node at a time.
const nodesPerRun = 1

// buildInitialTestGroups builds a test group for each test on each target, and fails the tests that cannot run.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildInitialTestGroups
func buildInitialTestGroups(validationRequest *v1alpha1.ValidationRequest, tests *Tests,
	existingNodes map[string]bool) (groups []v1alpha1.TestGroupStatus, failedGroupsPresent bool, skippedTests []string) {
	nodes := make([]string, 0, len(existingNodes))
	for n := range existingNodes {
		nodes = append(nodes, n)
	}

	sort.Strings(nodes)

	nodeGroups := nodeGroupTargets(validationRequest)

	now := metav1.Now()

	for _, testName := range validationRequest.Spec.Tests {
		testGroups, skipped := initialTestGroupsOfTest(validationRequest, tests, testName, nodes, nodeGroups, now)
		if skipped {
			skippedTests = append(skippedTests, testName)

			continue
		}

		for i := range testGroups {
			testGroups[i].Name = groupName(testGroups[i].Tests, i+1)

			if testGroups[i].Phase == v1alpha1.ValidationPhaseFailed {
				failedGroupsPresent = true
			}
		}

		groups = append(groups, testGroups...)
	}

	return groups, failedGroupsPresent, skippedTests
}

// initialTestGroupsOfTest builds the test groups of testName, or reports true when its BatchFailurePolicy skips it.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildInitialTestGroups
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: addTestToGroups
func initialTestGroupsOfTest(validationRequest *v1alpha1.ValidationRequest, tests *Tests, testName string,
	nodes, nodeGroups []string, now metav1.Time) ([]v1alpha1.TestGroupStatus, bool) {
	currentTestConfig, unsupported := tests.get(testName)

	var testGroups []v1alpha1.TestGroupStatus

	switch {
	case unsupported != "":
		for _, n := range nodes {
			testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, n, []string{n},
				unsupported))
		}

		return append(testGroups, failedNodeGroupTestGroups(validationRequest, testName, nodeGroups, unsupported)...),
			false
	case nodesPerRun < int(currentTestConfig.spec.MinimumNodesPerBatch):
		if currentTestConfig.spec.BatchFailurePolicy == v1alpha1.BatchFailurePolicyIgnore {
			return nil, true
		}

		for _, n := range nodes {
			testGroups = append(testGroups, batchMinimumNotMetForInitialTestGroup(validationRequest, testName,
				currentTestConfig.spec, n, now))
		}
	default:
		for _, n := range nodes {
			testGroups = append(testGroups, v1alpha1.TestGroupStatus{
				Target: n,
				Tests:  []string{testName},
				Nodes:  []string{n},
				Phase:  v1alpha1.ValidationPhasePending,
			})
		}
	}

	return append(testGroups,
		failedNodeGroupTestGroups(validationRequest, testName, nodeGroups, nodeGroupsUnsupported)...), false
}

// failedNodeGroupTestGroups returns a failed test group of testName for each node group, with message as its result.
func failedNodeGroupTestGroups(validationRequest *v1alpha1.ValidationRequest, testName string, nodeGroups []string,
	message string) []v1alpha1.TestGroupStatus {
	var testGroups []v1alpha1.TestGroupStatus

	for _, target := range nodeGroups {
		testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, target, nil, message))
	}

	return testGroups
}

// nodeGroupsUnsupported is the message of the result of a test on a node group.
const nodeGroupsUnsupported = "the lifecycle controller tests only nodes yet, not node groups"

// nodeGroupTargets returns the node groups that the request targets, each as the label of its nodes.
func nodeGroupTargets(validationRequest *v1alpha1.ValidationRequest) []string {
	var nodeGroups []string

	for _, target := range validationRequest.Spec.Targets {
		if target.Selector != nil {
			nodeGroups = append(nodeGroups, target.Selector.Match)
		}
	}

	return nodeGroups
}

// failedInitialTestGroup returns a failed test group of testName on target and nodes, with message as its result.
func failedInitialTestGroup(validationRequest *v1alpha1.ValidationRequest, testName, target string, nodes []string,
	message string) v1alpha1.TestGroupStatus {
	group := v1alpha1.TestGroupStatus{
		Target: target,
		Tests:  []string{testName},
		Nodes:  nodes,
		Phase:  v1alpha1.ValidationPhaseFailed,
	}

	recordResults(validationRequest, &group, testReport{outcome: v1alpha1.ValidationOutcomeUnknown, message: message})

	return group
}

// batchMinimumNotMetForInitialTestGroup returns a failed test group of testName on node, with a failed attempt.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: batchMinimumNotMetForInitialTestGroup
func batchMinimumNotMetForInitialTestGroup(validationRequest *v1alpha1.ValidationRequest, testName string,
	testCfg v1alpha1.ValidationTestSpec, node string, now metav1.Time) v1alpha1.TestGroupStatus {
	group := v1alpha1.TestGroupStatus{
		Target: node,
		Tests:  []string{testName},
		Nodes:  []string{node},
		Phase:  v1alpha1.ValidationPhaseFailed,
		Attempts: []v1alpha1.AttemptStatus{{
			Phase:         v1alpha1.ValidationPhaseFailed,
			FailureReason: v1alpha1.ValidationFailureBatchMinimumNotMet,
			EndTime:       &now,
		}},
	}

	recordResults(validationRequest, &group, testReport{
		outcome: v1alpha1.ValidationOutcomeUnknown,
		message: fmt.Sprintf("the test needs %d nodes in a run, and the lifecycle controller runs each test on %d "+
			"node", testCfg.MinimumNodesPerBatch, nodesPerRun),
	})

	return group
}

// buildSkippedStatus adds nodes and tests to the skipped status, and returns it.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildSkippedStatus
func buildSkippedStatus(existing *v1alpha1.SkippedStatus, nodes, tests []string) *v1alpha1.SkippedStatus {
	skipped := appendSkipped(existing, nodes, false)
	return appendSkipped(skipped, tests, true)
}

// newTestGroupPhaseAfterAttempt returns Pending while a failed test group has retries, and Failed after the last.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: newTestGroupPhaseAfterAttempt
func newTestGroupPhaseAfterAttempt(numAttempts, maxRetries int) v1alpha1.ValidationPhase {
	if numAttempts <= maxRetries {
		return v1alpha1.ValidationPhasePending
	}

	return v1alpha1.ValidationPhaseFailed
}

// removeDeletedNodesFromTestGroup removes the deleted nodes from g, skips them, and returns the next phase of g.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: removeDeletedNodesFromTestGroup
func removeDeletedNodesFromTestGroup(ctx context.Context, validationRequest *v1alpha1.ValidationRequest,
	g *v1alpha1.TestGroupStatus, deletedNodes []string, tests *Tests) v1alpha1.ValidationPhase {
	remainingNodes := removeFromSlice(g.Nodes, deletedNodes)
	skipped := appendSkipped(validationRequest.Status.Skipped, deletedNodes, false)

	var remainingTests, newSkippedTests []string

	batchFailed := false

	retries := 0

	for i := 0; i < len(g.Tests) && !batchFailed; i++ {
		testName := g.Tests[i]

		testCfg, _ := tests.get(testName)
		if testCfg == nil {
			batchFailed = true

			continue
		}

		retries = max(retries, int(testCfg.spec.Retries))

		if len(remainingNodes) < int(testCfg.spec.MinimumNodesPerBatch) {
			if testCfg.spec.BatchFailurePolicy == v1alpha1.BatchFailurePolicyFail {
				batchFailed = true
			} else {
				skipped = appendSkipped(skipped, []string{testName}, true)
				newSkippedTests = append(newSkippedTests, testName)
			}
		} else {
			remainingTests = append(remainingTests, testName)
		}
	}

	if len(newSkippedTests) > 0 {
		klog.FromContext(ctx).Info("Skipping tests: node deletion dropped the group below its batch minimum",
			"testGroup", g.Name, "tests", newSkippedTests)
	}

	var nextPhase v1alpha1.ValidationPhase

	switch {
	case batchFailed:
		nextPhase = v1alpha1.ValidationPhaseFailed
	case len(remainingTests) == 0:
		nextPhase = v1alpha1.ValidationPhaseSucceeded
	default:
		nextPhase = newTestGroupPhaseAfterAttempt(len(g.Attempts), retries)
	}

	g.Nodes = remainingNodes
	g.Phase = nextPhase
	validationRequest.Status.Skipped = skipped

	return nextPhase
}

// allNodesSkipped reports whether the request skipped each node that it targets, and has no node group target.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: allNodesSkipped
func allNodesSkipped(vr *v1alpha1.ValidationRequest) bool {
	if len(nodeGroupTargets(vr)) > 0 || vr.Status.Skipped == nil {
		return false
	}

	skipped := make(map[string]bool, len(vr.Status.Skipped.Nodes))
	for _, n := range vr.Status.Skipped.Nodes {
		skipped[n] = true
	}

	for _, name := range vr.TargetNodeNames() {
		if !skipped[name] {
			return false
		}
	}

	return true
}

// appendSkipped adds the new items to the skipped tests or the skipped nodes.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: appendSkipped
func appendSkipped(skipped *v1alpha1.SkippedStatus, items []string, isTests bool) *v1alpha1.SkippedStatus {
	if len(items) == 0 {
		return skipped
	}

	if skipped == nil {
		skipped = &v1alpha1.SkippedStatus{}
	}

	existing := skipped.Nodes
	if isTests {
		existing = skipped.Tests
	}

	seen := make(map[string]bool, len(existing))
	for _, s := range existing {
		seen[s] = true
	}

	for _, s := range items {
		if !seen[s] {
			existing = append(existing, s)
			seen[s] = true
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
	for _, s := range toRemove {
		remove[s] = true
	}

	var result []string

	for _, s := range items {
		if !remove[s] {
			result = append(result, s)
		}
	}

	return result
}

// groupName returns the name of a test group: its sorted tests, the suffix and the index.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupName
func groupName(tests []string, index int) string {
	sorted := append([]string{}, tests...)
	sort.Strings(sorted)

	return fmt.Sprintf("%s%s%d", strings.Join(sorted, "-"), groupNameSuffix, index)
}
