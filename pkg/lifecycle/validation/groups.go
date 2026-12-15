package validation

import (
	"context"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

const groupNameSuffix = "-group-"

// nodesPerRun is the number of nodes of a run. The lifecycle controller runs each test on one node at a time: it does
// not batch the nodes of a request, as the lifecycle-manager of NVSentinel does for a test that supports batching.
const nodesPerRun = 1

/*
buildInitialTestGroups builds one test group for each test on each target, as the lifecycle-manager of NVSentinel
builds one test group for each node of a test that does not support batching. The groups of a test are in the order of
the node names, and the groups of the node groups come last.

A test that cannot run gives failed groups with no attempt, and a result that says why:
  - No ValidationTest had the name when the lifecycle controller started, or the controller cannot run the test (see
    LoadTests).
  - The target is a node group. The lifecycle controller tests only nodes yet.
  - The test needs more nodes in a run than nodesPerRun, and its BatchFailurePolicy is Fail. Each group then has a
    failed attempt with the reason BatchMinimumNotMet, as in NVSentinel. With the BatchFailurePolicy Ignore, the test
    is skipped.
*/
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
		currentTestConfig, unsupported := tests.get(testName)

		var testGroups []v1alpha1.TestGroupStatus

		switch {
		case unsupported != "":
			for _, n := range nodes {
				testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, n, []string{n},
					unsupported))
			}

			for _, target := range nodeGroups {
				testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, target, nil,
					unsupported))
			}
		case nodesPerRun < int(currentTestConfig.spec.MinimumNodesPerBatch):
			if currentTestConfig.spec.BatchFailurePolicy == v1alpha1.BatchFailurePolicyIgnore {
				skippedTests = append(skippedTests, testName)

				continue
			}

			for _, n := range nodes {
				testGroups = append(testGroups, batchMinimumNotMetForInitialTestGroup(validationRequest, testName,
					currentTestConfig.spec, n, now))
			}

			for _, target := range nodeGroups {
				testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, target, nil,
					nodeGroupsUnsupported))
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

			for _, target := range nodeGroups {
				testGroups = append(testGroups, failedInitialTestGroup(validationRequest, testName, target, nil,
					nodeGroupsUnsupported))
			}
		}

		// Each test group is uniquely identified by the test and the target it covers. To prevent long names from
		// long node names, we'll only use the test name and include the index of each group of the same test as
		// part of each name.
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

// targetNodeNames returns the nodes that the request targets by name.
func targetNodeNames(validationRequest *v1alpha1.ValidationRequest) []string {
	var names []string

	for _, target := range validationRequest.Spec.Targets {
		if target.Name != "" {
			names = append(names, target.Name)
		}
	}

	return names
}

// failedInitialTestGroup returns the failed group of the test testName on target, which cannot run, with its result.
// nodes is the node of a node target, and nil for a node group.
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

func buildSkippedStatus(existing *v1alpha1.SkippedStatus, nodes, tests []string) *v1alpha1.SkippedStatus {
	skipped := appendSkipped(existing, nodes, false)
	return appendSkipped(skipped, tests, true)
}

func newTestGroupPhaseAfterAttempt(numAttempts, maxRetries int) v1alpha1.ValidationPhase {
	if numAttempts <= maxRetries {
		return v1alpha1.ValidationPhasePending
	}

	return v1alpha1.ValidationPhaseFailed
}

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

	// The group keeps its test, which names the kind of the resources of its attempts. A skipped test is in
	// status.skipped, and a group with a skipped test succeeds, so the test does not run again.
	g.Nodes = remainingNodes
	g.Phase = nextPhase
	validationRequest.Status.Skipped = skipped

	return nextPhase
}

// allNodesSkipped reports whether every node that the request targets was skipped. A request that targets a node
// group always has a node that was not skipped.
func allNodesSkipped(vr *v1alpha1.ValidationRequest) bool {
	if len(nodeGroupTargets(vr)) > 0 || vr.Status.Skipped == nil {
		return false
	}

	skipped := make(map[string]bool, len(vr.Status.Skipped.Nodes))
	for _, n := range vr.Status.Skipped.Nodes {
		skipped[n] = true
	}

	for _, name := range targetNodeNames(vr) {
		if !skipped[name] {
			return false
		}
	}

	return true
}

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

func groupName(tests []string, index int) string {
	sorted := append([]string{}, tests...)
	sort.Strings(sorted)

	return fmt.Sprintf("%s%s%d", strings.Join(sorted, "-"), groupNameSuffix, index)
}
