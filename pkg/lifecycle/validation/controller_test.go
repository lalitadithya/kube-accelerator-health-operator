package validation

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// testBuilder builds a ValidationTest with one kind of template.
type testBuilder func(name string, opts ...testOption) *v1alpha1.ValidationTest

var _ = Describe("ValidationRequest controller", func() {
	Context("group construction", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		// Each entry runs the test with one kind of template.
		DescribeTable("request for one node and one test",
			func(ctx SpecContext, newTest testBuilder, r report, result v1alpha1.ValidationResult) {
				h := newHarness(ctx, newTest("basic"))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				grp := groupName([]string{"basic"}, 1)

				vr := h.run(ctx, vrName, h.finishing(r))

				result.Target, result.Test = nodeName, "basic"
				Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
					Phase: v1alpha1.ValidationPhaseSucceeded,
					TestGroups: []v1alpha1.TestGroupStatus{{
						Name:   grp,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  v1alpha1.ValidationPhaseSucceeded,
						Attempts: []v1alpha1.AttemptStatus{{
							ObjectName: attemptObjectName(vrName, grp, 1),
							Phase:      v1alpha1.ValidationPhaseSucceeded,
						}},
					}},
					Results: []v1alpha1.ValidationResult{result},
				}))
			},
			Entry("a Job, whose test container writes a result", testBuilder(jobTest),
				report{exitCode: 0, message: `{"metrics":{"busbw_gbps":420.5},"message":"passed"}`},
				v1alpha1.ValidationResult{
					Outcome: v1alpha1.ValidationOutcomePassed,
					Metrics: map[string]string{"busbw_gbps": "420.5"},
					Message: "passed",
				}),
			Entry("a Pod, whose test container writes no result", testBuilder(podTest), passed,
				v1alpha1.ValidationResult{Outcome: v1alpha1.ValidationOutcomePassed}),
			Entry("a test runner, which reports a message with its condition", testBuilder(runnerTest),
				report{exitCode: 0, message: "passed"},
				v1alpha1.ValidationResult{Outcome: v1alpha1.ValidationOutcomePassed, Message: "passed"}),
		)

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction batches multiple nodes into one group when node batching is true
		// A deliberate difference: the controller runs each test on one node at a time (nodesPerRun), so each node
		// gets its own test group.
		It("runs a test that supports batches of nodes in a test group for each node", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withBatching()))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
			grp1, grp2 := groupName([]string{"basic"}, 1), groupName([]string{"basic"}, 2)

			vr := h.run(ctx, vrName, h.finishing(passed))

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.TestGroups).To(Equal([]v1alpha1.TestGroupStatus{
				{
					Name:   grp1,
					Target: node1,
					Tests:  []string{"basic"},
					Nodes:  []string{node1},
					Phase:  v1alpha1.ValidationPhaseSucceeded,
					Attempts: []v1alpha1.AttemptStatus{{
						ObjectName: attemptObjectName(vrName, grp1, 1),
						Phase:      v1alpha1.ValidationPhaseSucceeded,
					}},
				},
				{
					Name:   grp2,
					Target: node2,
					Tests:  []string{"basic"},
					Nodes:  []string{node2},
					Phase:  v1alpha1.ValidationPhaseSucceeded,
					Attempts: []v1alpha1.AttemptStatus{{
						ObjectName: attemptObjectName(vrName, grp2, 1),
						Phase:      v1alpha1.ValidationPhaseSucceeded,
					}},
				},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction produces four groups when both node batching and test batching are disabled
		It("produces four groups when both node batching and test batching are disabled", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "test-a", "test-b")

			vr := h.run(ctx, vrName, h.finishing(passed))

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.TestGroups).To(HaveLen(4))

			for _, g := range vr.Status.TestGroups {
				Expect(g.Tests).To(HaveLen(1))
				Expect(g.Nodes).To(HaveLen(1))
				Expect(g.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			}
		})
	})

	Context("pending phase", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase succeeds immediately when all nodes are deleted
		It("succeeds immediately when all nodes are deleted", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
			deleteNode(ctx, node1)
			deleteNode(ctx, node2)

			vr := h.run(ctx, vrName)

			Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
				Phase:   v1alpha1.ValidationPhaseSucceeded,
				Skipped: &v1alpha1.SkippedStatus{Nodes: []string{node1, node2}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips the deleted node and continues with the remaining node
		It("skips the deleted node and continues with the remaining node", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
			deleteNode(ctx, node2)

			vr := h.run(ctx, vrName, h.finishing(passed))

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.Skipped).NotTo(BeNil())
			Expect(vr.Status.Skipped.Nodes).To(ConsistOf(node2))
			Expect(vr.Status.TestGroups).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Nodes).To(Equal([]string{node1}))
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName([]string{"basic"}, 1)))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase fails immediately when the batch minimum is not met and BatchFailurePolicyFail is fail
		// A deliberate difference: the controller runs each test on one node, so a batch minimum above one node always
		// fails.
		It("fails immediately when the batch minimum is not met and BatchFailurePolicyFail is fail",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withBatchMinimum(2, v1alpha1.BatchFailurePolicyFail)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")

				vr := h.run(ctx, vrName)

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(vr.Status.TestGroups).To(HaveLen(1))
				Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName([]string{"basic"}, 1)))
				Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).
					To(Equal(v1alpha1.ValidationFailureBatchMinimumNotMet))
				Expect(vr.Status.Results).To(Equal([]v1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: v1alpha1.ValidationOutcomeUnknown,
					Message: "the test needs 2 nodes in a run, and the lifecycle controller runs each test on 1 node",
				}}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore
		It("skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withBatchMinimum(2, v1alpha1.BatchFailurePolicyIgnore)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")

				vr := h.run(ctx, vrName)

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(vr.Status.TestGroups).To(BeEmpty())
				Expect(vr.Status.Skipped).NotTo(BeNil())
				Expect(vr.Status.Skipped.Tests).To(ConsistOf("basic"))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips one test and proceeds to running when only one test's batch minimum is met
		It("skips one test and proceeds to running when only one test's batch minimum is met", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("test-a"),
				jobTest("test-b", withBatchMinimum(2, v1alpha1.BatchFailurePolicyIgnore)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

			vr := h.run(ctx, vrName, h.finishing(passed))

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.TestGroups).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName([]string{"test-a"}, 1)))
			Expect(vr.Status.TestGroups[0].Tests).To(Equal([]string{"test-a"}))
			Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.Skipped).NotTo(BeNil())
			Expect(vr.Status.Skipped.Tests).To(ConsistOf("test-b"))
		})
	})

	Context("running phase", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase runs groups sequentially when they share a node
		It("runs groups sequentially when they share a node", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			Expect(vr.Status.TestGroups).To(HaveLen(2))
			Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{
				v1alpha1.ValidationPhaseRunning: 1,
				v1alpha1.ValidationPhasePending: 1,
			}), "one group runs while the other waits for the shared node")

			h.finishRunning(ctx, vr, passed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 10)
			Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{
				v1alpha1.ValidationPhaseSucceeded: 1,
				v1alpha1.ValidationPhaseRunning:   1,
			}), "the first group succeeded, and the second one runs")

			h.finishRunning(ctx, vr, passed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, 10)

			for _, g := range vr.Status.TestGroups {
				Expect(g.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(g.Attempts).To(HaveLen(1))
			}
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a new pending group if another pending group still has existing retries
		It("does not start a new pending group if another pending group still has existing retries",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("test-a", withRetries(1)), jobTest("test-b", withRetries(1)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")
				// The test resource of the failed attempt stays in its foreground deletion.
				h.holdDeletions = true

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(vr.Status.TestGroups).To(HaveLen(2))

				var runningGroupName, pendingGroupName, runningTest, runningObject string

				for _, g := range vr.Status.TestGroups {
					switch g.Phase {
					case v1alpha1.ValidationPhaseRunning:
						runningGroupName, runningTest, runningObject = g.Name, g.Tests[0], g.Attempts[0].ObjectName
					case v1alpha1.ValidationPhasePending:
						pendingGroupName = g.Name
						Expect(g.Attempts).To(BeEmpty(), "the never-started group should have no attempts yet")
					case v1alpha1.ValidationPhaseSucceeded, v1alpha1.ValidationPhaseFailed:
					}
				}

				Expect(runningGroupName).NotTo(BeEmpty())
				Expect(pendingGroupName).NotTo(BeEmpty())

				// The attempt has a retry, so its test group goes back to Pending, not to Failed.
				h.finish(ctx, runningTest, runningObject, failed)
				afterFailure := h.passes(ctx, vrName, 5)

				var retryOwedGroup, neverStartedGroup v1alpha1.TestGroupStatus

				for _, g := range afterFailure.Status.TestGroups {
					switch g.Name {
					case runningGroupName:
						retryOwedGroup = g
					case pendingGroupName:
						neverStartedGroup = g
					}
				}

				Expect(retryOwedGroup.Phase).To(Equal(v1alpha1.ValidationPhasePending), "the failed group should be pending")
				Expect(retryOwedGroup.Attempts).To(HaveLen(1), "the failed group should not have retried yet")
				Expect(neverStartedGroup.Phase).To(Equal(v1alpha1.ValidationPhasePending))
				Expect(neverStartedGroup.Attempts).To(BeEmpty(),
					"should not start a new group if the failed group still has retries")
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase runs groups concurrently when MaxConcurrentGroups is greater than 1 and groups have no node overlap
		// The controller has no MaxConcurrentGroups: it starts every test group whose node is free.
		It("runs groups concurrently when groups have no node overlap", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{v1alpha1.ValidationPhaseRunning: 2}))

			h.finishRunning(ctx, vr, passed)
			h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, 10)
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group after another group fails
		// The controller has no MaxConcurrentGroups: the pending test group waits for the node that it shares with the
		// test group that fails.
		It("does not start a pending group after another group fails", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			h.finishRunning(ctx, vr, failed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseFailed, 10)

			var pendingGroups []v1alpha1.TestGroupStatus

			for _, g := range vr.Status.TestGroups {
				if g.Phase == v1alpha1.ValidationPhasePending {
					pendingGroups = append(pendingGroups, g)
				}
			}

			Expect(pendingGroups).To(HaveLen(1), "the second group should remain pending")
			Expect(pendingGroups[0].Attempts).To(BeEmpty())
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase allows a currently running group to finish when another group fails
		It("allows a currently running group to finish when another group fails", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			Expect(vr.Status.TestGroups).To(HaveLen(2))

			h.finish(ctx, "basic", lastObject(group(vr, "basic", node1)), failed)
			vr = h.passes(ctx, vrName, 1)
			Expect(group(vr, "basic", node2).Phase).To(Equal(v1alpha1.ValidationPhaseRunning))

			h.finishRunning(ctx, vr, passed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseFailed, 10)
			Expect(group(vr, "basic", node2).Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase fails a pending group without starting it when its nodes are deleted below the batch minimum with BatchFailurePolicyFail is set to fail
		// The controller has no MaxConcurrentGroups, so test-b waits for the nodes of test-a. test-a ignores a batch
		// below its minimum. So the deletion of node2 fails only the pending test group of test-b on node2.
		It("fails a pending group without starting it when its node is deleted below the batch minimum with BatchFailurePolicyFail is set to fail",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("test-a", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)),
					jobTest("test-b"))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "test-a", "test-b")

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{
					v1alpha1.ValidationPhaseRunning: 2,
					v1alpha1.ValidationPhasePending: 2,
				}))

				// Delete node2 while the test groups of test-a run. Then the test group of test-a on node1 passes.
				deleteNode(ctx, node2)
				h.finish(ctx, "test-a", lastObject(group(vr, "test-a", node1)), passed)

				vr = h.run(ctx, vrName, h.finishing(passed))

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))

				var noAttemptFailedGroups []string

				for _, g := range vr.Status.TestGroups {
					if g.Phase == v1alpha1.ValidationPhaseFailed && len(g.Attempts) == 0 {
						noAttemptFailedGroups = append(noAttemptFailedGroups, g.Target)
					}
				}

				Expect(noAttemptFailedGroups).To(Equal([]string{node2}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase succeeds a pending group without starting it when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set to ignore
		It("succeeds a pending group without starting it when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set to ignore",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("test-a", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)),
					jobTest("test-b", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "test-a", "test-b")

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)

				// Delete node2 while the test groups of test-a run. Then the test group of test-a on node1 passes.
				deleteNode(ctx, node2)
				h.finish(ctx, "test-a", lastObject(group(vr, "test-a", node1)), passed)

				vr = h.run(ctx, vrName, h.finishing(passed))

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))

				var noAttemptSucceededGroups []string

				for _, g := range vr.Status.TestGroups {
					if g.Phase == v1alpha1.ValidationPhaseSucceeded && len(g.Attempts) == 0 {
						noAttemptSucceededGroups = append(noAttemptSucceededGroups, g.Target)
					}
				}

				Expect(noAttemptSucceededGroups).To(Equal([]string{node2}))
				Expect(vr.Status.Skipped).NotTo(BeNil())
				Expect(vr.Status.Skipped.Nodes).To(ConsistOf(node2))
				Expect(vr.Status.Skipped.Tests).To(ConsistOf("test-a", "test-b"))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not mutate a VR that is already terminal
		It("does not mutate a VR that is already terminal", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			h.finishRunning(ctx, vr, passed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, 5)

			after := h.passes(ctx, vrName, 1)
			Expect(after.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(after.Status.CompletionTime).To(Equal(vr.Status.CompletionTime))
			Expect(after.ResourceVersion).To(Equal(vr.ResourceVersion))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group until the previous attempt's provider resource is deleted
		It("does not start a pending group until the previous attempt's provider resource is deleted",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withRetries(1)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				// The garbage collector leaves the foreground deletion in place until the spec lets it go.
				h.holdDeletions = true

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName
				h.finish(ctx, "basic", objectName, failed)

				afterFirstPass := h.passes(ctx, vrName, 1)
				Expect(afterFirstPass.Status.TestGroups[0].Attempts).To(HaveLen(1))
				Expect(afterFirstPass.Status.TestGroups[0].Attempts[0].EndTime).NotTo(BeNil())

				stillWaiting := h.passes(ctx, vrName, 5)
				Expect(stillWaiting.Status.TestGroups[0].Attempts).To(HaveLen(1))

				job, exists := h.object(ctx, "basic", objectName)
				Expect(exists).To(BeTrue())
				Expect(job.GetDeletionTimestamp()).NotTo(BeNil())

				// The garbage collector removes the finalizer of the foreground deletion.
				h.holdDeletions = false
				h.collectGarbage(ctx)

				finalVR := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(finalVR.Status.TestGroups[0].Attempts).To(HaveLen(2))
			})
	})

	Context("group failures", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures marks the request as failed when no retries configured
		// Each entry fails the test as one kind of template reports a failure.
		DescribeTable("marks the request as failed when no retries configured",
			func(ctx SpecContext, newTest func(name string) *v1alpha1.ValidationTest, r report,
				result v1alpha1.ValidationResult) {
				h := newHarness(ctx, newTest("basic"))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				grp := groupName([]string{"basic"}, 1)

				vr := h.run(ctx, vrName, h.finishing(r))

				result.Target, result.Test = nodeName, "basic"
				Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
					Phase: v1alpha1.ValidationPhaseFailed,
					TestGroups: []v1alpha1.TestGroupStatus{{
						Name:   grp,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  v1alpha1.ValidationPhaseFailed,
						Attempts: []v1alpha1.AttemptStatus{{
							ObjectName:    attemptObjectName(vrName, grp, 1),
							Phase:         v1alpha1.ValidationPhaseFailed,
							FailureReason: v1alpha1.ValidationFailureTestFailed,
						}},
					}},
					Results: []v1alpha1.ValidationResult{result},
				}))
			},
			Entry("a Job whose test container fails, with a result",
				func(name string) *v1alpha1.ValidationTest { return jobTest(name) },
				report{exitCode: 1, message: `{"errorCode":"XID_79","metrics":{"temperature_c":"91"},` +
					`"message":"The GPU fell off the bus"}`},
				v1alpha1.ValidationResult{
					Outcome:   v1alpha1.ValidationOutcomeFailed,
					ErrorCode: "XID_79",
					Metrics:   map[string]string{"temperature_c": "91"},
					Message:   "The GPU fell off the bus",
				}),
			Entry("a Job whose test container cannot tell",
				func(name string) *v1alpha1.ValidationTest { return jobTest(name) },
				report{exitCode: exitCodeUnknown, message: "no DCGM hostengine Service resolved"},
				v1alpha1.ValidationResult{
					Outcome: v1alpha1.ValidationOutcomeUnknown,
					Message: "no DCGM hostengine Service resolved",
				}),
			Entry("a Job whose result does not match passIf",
				func(name string) *v1alpha1.ValidationTest {
					return jobTest(name, withPassIf("double(status.metrics.busbw_gbps) >= 400.0"))
				},
				report{exitCode: 0, message: `{"metrics":{"busbw_gbps":251.7}}`},
				v1alpha1.ValidationResult{
					Outcome: v1alpha1.ValidationOutcomeFailed,
					Metrics: map[string]string{"busbw_gbps": "251.7"},
					Message: "the result does not match passIf",
				}),
			Entry("a Pod whose test container fails with no result",
				func(name string) *v1alpha1.ValidationTest { return podTest(name) }, failed,
				v1alpha1.ValidationResult{
					Outcome: v1alpha1.ValidationOutcomeFailed,
					Message: "the test container exited with code 1 (Error)",
				}),
			Entry("a test runner whose run fails",
				func(name string) *v1alpha1.ValidationTest { return runnerTest(name) },
				report{exitCode: 1, message: "The bus bandwidth is below the threshold"},
				v1alpha1.ValidationResult{
					Outcome: v1alpha1.ValidationOutcomeFailed,
					Message: "The bus bandwidth is below the threshold",
				}),
		)

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures retries and ultimately fails when all retries are exhausted
		It("retries and ultimately fails when all retries are exhausted", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withRetries(1)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			grp := groupName([]string{"basic"}, 1)

			vr := h.run(ctx, vrName, h.finishing(failed))

			Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
				Phase: v1alpha1.ValidationPhaseFailed,
				TestGroups: []v1alpha1.TestGroupStatus{{
					Name:   grp,
					Target: nodeName,
					Tests:  []string{"basic"},
					Nodes:  []string{nodeName},
					Phase:  v1alpha1.ValidationPhaseFailed,
					Attempts: []v1alpha1.AttemptStatus{
						{
							ObjectName:    attemptObjectName(vrName, grp, 1),
							Phase:         v1alpha1.ValidationPhaseFailed,
							FailureReason: v1alpha1.ValidationFailureTestFailed,
						},
						{
							ObjectName:    attemptObjectName(vrName, grp, 2),
							Phase:         v1alpha1.ValidationPhaseFailed,
							FailureReason: v1alpha1.ValidationFailureTestFailed,
						},
					},
				}},
				Results: []v1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: v1alpha1.ValidationOutcomeFailed,
					Message: "the test container exited with code 1 (Error)",
				}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures succeeds after one retry when the first attempt fails and the second succeeds
		It("succeeds after one retry when the first attempt fails and the second succeeds", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withRetries(1)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			grp := groupName([]string{"basic"}, 1)

			vr := h.run(ctx, vrName, h.finishing(failed), h.finishing(passed))

			Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
				Phase: v1alpha1.ValidationPhaseSucceeded,
				TestGroups: []v1alpha1.TestGroupStatus{{
					Name:   grp,
					Target: nodeName,
					Tests:  []string{"basic"},
					Nodes:  []string{nodeName},
					Phase:  v1alpha1.ValidationPhaseSucceeded,
					Attempts: []v1alpha1.AttemptStatus{
						{
							ObjectName:    attemptObjectName(vrName, grp, 1),
							Phase:         v1alpha1.ValidationPhaseFailed,
							FailureReason: v1alpha1.ValidationFailureTestFailed,
						},
						{
							ObjectName: attemptObjectName(vrName, grp, 2),
							Phase:      v1alpha1.ValidationPhaseSucceeded,
						},
					},
				}},
				Results: []v1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: v1alpha1.ValidationOutcomePassed,
				}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures deletes the failed attempt's provider resource before starting the retry
		It("deletes the failed attempt's provider resource before starting the retry", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withRetries(1)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			firstObjectName := vr.Status.TestGroups[0].Attempts[0].ObjectName

			h.finishRunning(ctx, vr, failed)
			vr = h.passes(ctx, vrName, 1)
			Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhasePending))
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Attempts[0].Phase).To(Equal(v1alpha1.ValidationPhaseFailed))

			// The format: the pass after the record of the failed attempt deletes its test resource.
			h.passes(ctx, vrName, 1)
			_, exists := h.object(ctx, "basic", firstObjectName)
			Expect(exists).To(BeFalse())

			vr = h.passes(ctx, vrName, 1)
			Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(2))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt with TestTimeout
		// A timeout of 0 means no limit here, so the attempt runs past a short timeout.
		It("fails the attempt with TestTimeout", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withTimeout(time.Second)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			// The format: the passes that start the attempt can take longer than its timeout, so the loop runs them all.
			Eventually(func(g Gomega) {
				g.Expect(h.pass(ctx, vrName)).To(Succeed())
				g.Expect(get(ctx, vrName).Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
			}).Should(Succeed())

			vr := get(ctx, vrName)
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName([]string{"basic"}, 1)))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureTestTimeout))
			Expect(vr.Status.Results).To(Equal([]v1alpha1.ValidationResult{{
				Target:  nodeName,
				Test:    "basic",
				Outcome: v1alpha1.ValidationOutcomeFailed,
				Message: "the test did not finish in 1s",
			}}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures treats an externally deleted provider resource as a test failure
		It("treats an externally deleted provider resource as a test failure", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			objectName := attemptObjectName(vrName, groupName([]string{"basic"}, 1), 1)

			vr := h.run(ctx, vrName, func(ctx context.Context, _ *v1alpha1.ValidationRequest) {
				job := &unstructured.Unstructured{}
				job.SetGroupVersionKind(jobGVK)
				job.SetNamespace(h.namespace)
				job.SetName(objectName)
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, job,
					client.PropagationPolicy(metav1.DeletePropagationBackground)))).To(Succeed())
			})

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureTestFailed))
			Expect(vr.Status.Results).To(Equal([]v1alpha1.ValidationResult{{
				Target:  nodeName,
				Test:    "basic",
				Outcome: v1alpha1.ValidationOutcomeUnknown,
				Message: "Job " + objectName + " no longer exists",
			}}))
		})
	})

	Context("node deletion while running", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running fails the group even with retries configured when a deleted node violates the batch minimum (non-retryable)
		// A test group has one node, so the deleted node drops it below its minimum of one.
		It("fails the group even with retries configured when a deleted node violates the batch minimum (non-retryable)",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withRetries(2)))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

				h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)

				// Delete one node while its group runs.
				deleteNode(ctx, node2)
				vr := h.passes(ctx, vrName, 1)

				deleted := group(vr, "basic", node2)
				Expect(deleted.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(deleted.Attempts).To(HaveLen(1))
				Expect(deleted.Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureNodeDeleted))
				Expect(deleted.Attempts[0].FailedNodes).To(Equal([]string{node2}))

				vr = h.run(ctx, vrName, h.finishing(passed))

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(vr.Status.Skipped).NotTo(BeNil())
				Expect(vr.Status.Skipped.Nodes).To(ConsistOf(node2))
				Expect(vr.Status.Results).To(ConsistOf(
					v1alpha1.ValidationResult{Target: node1, Test: "basic", Outcome: v1alpha1.ValidationOutcomePassed},
					v1alpha1.ValidationResult{Target: node2, Test: "basic", Outcome: v1alpha1.ValidationOutcomeUnknown,
						Message: "the node was deleted"},
				))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running skips the test and marks the group successful when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set
		It("skips the test and marks the group successful when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")

				vr := h.run(ctx, vrName, func(ctx context.Context, _ *v1alpha1.ValidationRequest) {
					deleteNode(ctx, nodeName)
				})

				Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName([]string{"basic"}, 1)))
				Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(vr.Status.Skipped).NotTo(BeNil())
				Expect(vr.Status.Skipped.Nodes).To(ConsistOf(nodeName))
				Expect(vr.Status.Skipped.Tests).To(ConsistOf("basic"))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running marks the request as successful when all nodes are deleted during running despite a failed group
		It("marks the request as successful when all nodes are deleted during running despite a failed group",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyFail)))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{v1alpha1.ValidationPhaseRunning: 2}))

				deleteNode(ctx, node1)
				deleteNode(ctx, node2)
				finalVR := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, 15)

				Expect(countPhases(finalVR)).To(Equal(map[v1alpha1.ValidationPhase]int{v1alpha1.ValidationPhaseFailed: 2}))
			})
	})

	Context("multiple requests", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests runs two requests concurrently when there's no node overlap
		It("runs two requests concurrently when there's no node overlap", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			nodeA, nodeB := h.name("node-a"), h.name("node-b")
			vrA, vrB := h.name("vr-a"), h.name("vr-b")
			h.createNodes(ctx, nodeA, nodeB)
			h.createRequest(ctx, vrA, []string{nodeA}, "basic")
			h.createRequest(ctx, vrB, []string{nodeB}, "basic")

			runningA := h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseRunning, 5)
			runningB := h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseRunning, 5)

			h.finishRunning(ctx, runningA, passed)
			h.finishRunning(ctx, runningB, passed)

			h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseSucceeded, 10)
			h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseSucceeded, 10)
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request succeeds
		It("blocks a second request in pending from node overlap, unblocks when the first request succeeds",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic"))
				nodeName, vrA, vrB := h.name("node"), h.name("vr-a"), h.name("vr-b")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrA, []string{nodeName}, "basic")
				h.createRequest(ctx, vrB, []string{nodeName}, "basic")

				runningA := h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseRunning, 5)

				pendingB := h.passes(ctx, vrB, 2)
				Expect(pendingB.Status.Phase).To(Equal(v1alpha1.ValidationPhasePending))
				Expect(pendingB.Status.TestGroups).To(BeEmpty())

				h.finishRunning(ctx, runningA, passed)
				h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseSucceeded, 10)

				runningB := h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseRunning, 10)
				h.finishRunning(ctx, runningB, passed)
				h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseSucceeded, 10)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request fails
		// The controller keeps no validation-state label on the node, so the spec checks no label.
		It("blocks a second request in pending from node overlap, unblocks when the first request fails",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic"))
				nodeName, vrA, vrB := h.name("node"), h.name("vr-a"), h.name("vr-b")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrA, []string{nodeName}, "basic")
				h.createRequest(ctx, vrB, []string{nodeName}, "basic")

				runningA := h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseRunning, 5)

				pendingB := h.passes(ctx, vrB, 2)
				Expect(pendingB.Status.Phase).To(Equal(v1alpha1.ValidationPhasePending))

				h.finishRunning(ctx, runningA, failed)
				h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseFailed, 10)

				runningB := h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseRunning, 10)
				h.finishRunning(ctx, runningB, passed)
				h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseSucceeded, 10)
			})
	})

	Context("request deletion", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller request deletion releases node annotations and removes the finalizer
		// A deliberate difference: the request has no finalizer, and the node has no annotation. A deleted request goes
		// at once and frees its node. The garbage collector deletes the test resources that it controls.
		It("releases the node of a deleted running request, which has no finalizer", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			nodeName, vrA, vrB := h.name("node"), h.name("vr-a"), h.name("vr-b")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrA, []string{nodeName}, "basic")
			h.createRequest(ctx, vrB, []string{nodeName}, "basic")

			runningA := h.passUntil(ctx, vrA, v1alpha1.ValidationPhaseRunning, 5)
			Expect(h.passes(ctx, vrB, 1).Status.Phase).To(Equal(v1alpha1.ValidationPhasePending))

			Expect(env.Client.Delete(ctx, runningA)).To(Succeed())
			Expect(get(ctx, vrA).Name).To(BeEmpty(), "the request has no finalizer")
			Expect(h.pass(ctx, vrA)).To(Succeed())

			job, exists := h.object(ctx, "basic", lastObject(&runningA.Status.TestGroups[0]))
			Expect(exists).To(BeTrue())
			Expect(metav1.IsControlledBy(job, runningA)).To(BeTrue(),
				"the garbage collector deletes the test resource with its request")

			h.passUntil(ctx, vrB, v1alpha1.ValidationPhaseRunning, 5)
		})
	})

	Context("status writes", func() {
		It("applies the status with its field manager, and keeps the conditions of a test group that the plugin sets",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic"))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)

				// The plugin of the test reports that it prepared the environment of the test group.
				vr.Status.TestGroups[0].Conditions = []metav1.Condition{{
					Type: v1alpha1.ConditionEnvironmentReady, Status: metav1.ConditionTrue, Reason: "Prepared",
					Message: "set by the plugin", LastTransitionTime: metav1.Now(),
				}}
				Expect(env.Client.Status().Update(ctx, vr)).To(Succeed())

				h.finishRunning(ctx, vr, passed)
				vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseSucceeded, 5)

				Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(vr.Status.TestGroups[0].Conditions).To(ConsistOf(
					HaveField("Type", v1alpha1.ConditionEnvironmentReady)))
				Expect(vr.ManagedFields).To(ContainElement(And(
					HaveField("Manager", Name),
					HaveField("Operation", metav1.ManagedFieldsOperationApply),
					HaveField("Subresource", "status"))))
			})
	})

	Context("test resources", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate renders all template context fields into the provider resource
		// The controller has no Go templates. It creates the template of the test runner as it is, with the nodes at
		// nodesPath, and with its own name, namespace and owner.
		It("renders the template, the nodes of the group, and the identity into the test runner resource",
			func(ctx SpecContext) {
				vt := runnerTest("basic")
				vt.Spec.Template.Raw = []byte(`{"apiVersion":"tests.example.com/v1alpha1","kind":"TestRun",` +
					`"metadata":{"labels":{"app.kubernetes.io/name":"nccl-all-reduce"}},` +
					`"spec":{"image":"test-image:latest","command":["bash","-c","echo hello"],` +
					`"env":[{"name":"ENV_KEY","value":"env-val"}],` +
					`"thresholds":{"bandwidthGBps":"150","goodputRatio":"0.9"}}}`)
				vt.Spec.NodesPath = "spec.target.nodeNames"
				h := newHarness(ctx, vt)
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				grp := groupName([]string{"basic"}, 1)

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(vr.Status.TestGroups).To(HaveLen(1))
				objectName := vr.Status.TestGroups[0].Attempts[0].ObjectName
				Expect(objectName).To(Equal(attemptObjectName(vrName, grp, 1)))

				u, exists := h.object(ctx, "basic", objectName)
				Expect(exists).To(BeTrue())
				Expect(u.GetNamespace()).To(Equal(h.namespace))
				Expect(u.GetLabels()).To(Equal(map[string]string{"app.kubernetes.io/name": "nccl-all-reduce"}))
				Expect(u.GetOwnerReferences()).To(Equal([]metav1.OwnerReference{{
					APIVersion:         v1alpha1.GroupVersion.String(),
					Kind:               "ValidationRequest",
					Name:               vrName,
					UID:                vr.UID,
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(false),
				}}))
				Expect(u.Object["spec"]).To(Equal(map[string]any{
					"image":      "test-image:latest",
					"command":    []any{"bash", "-c", "echo hello"},
					"env":        []any{map[string]any{"name": "ENV_KEY", "value": "env-val"}},
					"thresholds": map[string]any{"bandwidthGBps": "150", "goodputRatio": "0.9"},
					"target":     map[string]any{"nodeNames": []any{nodeName}},
				}))
			})
	})

	Context("with the manager", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		// The controller runs in a manager: the change of the Job of the attempt queues the request.
		It("runs a request to its end on the events of its test resources", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.startController(ctx)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			grp := groupName([]string{"basic"}, 1)

			Eventually(func(g Gomega) {
				vr := get(ctx, vrName)
				g.Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
				// The format: the record of the phase Running comes one pass before the start of the attempt.
				g.Expect(hasRunningAttempt(vr)).To(BeTrue())
				h.finishRunning(ctx, vr, passed)
			}).Should(Succeed())

			Eventually(func(g Gomega) {
				g.Expect(normalized(get(ctx, vrName).Status)).To(Equal(v1alpha1.ValidationRequestStatus{
					Phase: v1alpha1.ValidationPhaseSucceeded,
					TestGroups: []v1alpha1.TestGroupStatus{{
						Name:   grp,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  v1alpha1.ValidationPhaseSucceeded,
						Attempts: []v1alpha1.AttemptStatus{{
							ObjectName: attemptObjectName(vrName, grp, 1),
							Phase:      v1alpha1.ValidationPhaseSucceeded,
						}},
					}},
					Results: []v1alpha1.ValidationResult{{
						Target:  nodeName,
						Test:    "basic",
						Outcome: v1alpha1.ValidationOutcomePassed,
					}},
				}))
			}).Should(Succeed())

			Eventually(func() bool {
				_, exists := h.object(ctx, "basic", attemptObjectName(vrName, grp, 1))
				return exists
			}).Should(BeFalse(), "the controller deletes the Job of the finished attempt")
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request succeeds
		// The controller runs in a manager: the end of the first request queues the second one.
		It("starts a request that waits for its node when the request that runs on the node ends",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic"))
				nodeName, vrA, vrB := h.name("node"), h.name("vr-a"), h.name("vr-b")
				h.createNodes(ctx, nodeName)
				h.startController(ctx)

				h.createRequest(ctx, vrA, []string{nodeName}, "basic")
				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrA).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhaseRunning))

				h.createRequest(ctx, vrB, []string{nodeName}, "basic")
				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrB).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhasePending))
				Consistently(func() v1alpha1.ValidationPhase { return get(ctx, vrB).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhasePending))

				h.finishRunning(ctx, get(ctx, vrA), passed)
				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrA).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhaseSucceeded))

				Eventually(func(g Gomega) {
					vr := get(ctx, vrB)
					g.Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
					// The format: the record of the phase Running comes one pass before the start of the attempt.
					g.Expect(hasRunningAttempt(vr)).To(BeTrue())
					h.finishRunning(ctx, vr, passed)
				}).Should(Succeed())
				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrB).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhaseSucceeded))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt with TestTimeout
		// The controller runs in a manager: nothing changes during the attempt, and the requeue after the timeout of the
		// test catches it.
		It("fails the attempt with TestTimeout when nothing else queues the request", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withTimeout(2*time.Second)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.startController(ctx)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				Should(Equal(v1alpha1.ValidationPhaseFailed))

			vr := get(ctx, vrName)
			Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureTestTimeout))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running skips the test and marks the group successful when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set
		// The controller runs in a manager: the deletion of the Node queues the request.
		It("ends the run of a deleted node on the deletion of the Node", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.startController(ctx)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

			// The format: the record of the phase Running comes one pass before the start of the attempt.
			Eventually(func() bool { return hasRunningAttempt(get(ctx, vrName)) }).Should(BeTrue())

			deleteNode(ctx, nodeName)

			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				Should(Equal(v1alpha1.ValidationPhaseSucceeded))

			vr := get(ctx, vrName)
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureNodeDeleted))
			Expect(vr.Status.Skipped).To(Equal(&v1alpha1.SkippedStatus{
				Nodes: []string{nodeName},
				Tests: []string{"basic"},
			}))
		})
	})
})
