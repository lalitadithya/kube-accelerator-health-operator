package validation

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go

import (
	"context"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupNameSuffix
const groupNameSuffix = "-group-"

// nodesPerRun is the number of nodes of a run. The controller runs each test on one node at a time. The
// lifecycle-manager of NVSentinel puts several nodes in one run when the test supports batches.
const nodesPerRun = 1

// buildInitialTestGroups builds one test group for each test on each target. The test groups of a test follow the
// order of the node names, and the node groups come last. A test that cannot run gets failed test groups, with a
// result that says why:
//   - no ValidationTest had the name when the controller started, or the controller cannot run the test (see
//     [LoadTests]);
//   - the target is a node group: the controller tests only nodes yet;
//   - the test needs more nodes in a run than [nodesPerRun], and its BatchFailurePolicy is Fail. Each of its test
//     groups then has a failed attempt with the reason BatchMinimumNotMet.
//
// The BatchFailurePolicy Ignore skips such a test instead.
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

		// The name of a test group is the name of its test and an index, so a long node name does not make it long.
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

// initialTestGroupsOfTest builds the test groups of the test testName: one for each node, and then one for each node
// group. It reports true when the BatchFailurePolicy Ignore skips the test.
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

// failedNodeGroupTestGroups returns a failed test group of the test testName for each node group, with message as its
// result.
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

// failedInitialTestGroup returns a failed test group of the test testName on target, with message as its result.
// nodes holds the node of a node target, and is nil for a node group.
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

// batchMinimumNotMetForInitialTestGroup returns a failed test group of the test testName on node. Its attempt failed
// with the reason BatchMinimumNotMet.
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

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: buildSkippedStatus
func buildSkippedStatus(existing *v1alpha1.SkippedStatus, nodes, tests []string) *v1alpha1.SkippedStatus {
	skipped := appendSkipped(existing, nodes, false)
	return appendSkipped(skipped, tests, true)
}

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: newTestGroupPhaseAfterAttempt
func newTestGroupPhaseAfterAttempt(numAttempts, maxRetries int) v1alpha1.ValidationPhase {
	if numAttempts <= maxRetries {
		return v1alpha1.ValidationPhasePending
	}

	return v1alpha1.ValidationPhaseFailed
}

// removeDeletedNodesFromTestGroup removes the deleted nodes from g, adds them to the skipped nodes of the request, and
// returns the next phase of g. When a test of g no longer has its batch minimum, the BatchFailurePolicy Fail fails g,
// and Ignore skips the test.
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

	// g keeps its tests, because they give the kind of its test resources. A skipped test is in status.skipped, and
	// its test group succeeds, so the test does not run again.
	g.Nodes = remainingNodes
	g.Phase = nextPhase
	validationRequest.Status.Skipped = skipped

	return nextPhase
}

// allNodesSkipped reports whether the request skipped every node that it targets. A request that targets a node group
// always has a node that the request did not skip.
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

// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups.go: groupName
func groupName(tests []string, index int) string {
	sorted := append([]string{}, tests...)
	sort.Strings(sorted)

	return fmt.Sprintf("%s%s%d", strings.Join(sorted, "-"), groupNameSuffix, index)
}
