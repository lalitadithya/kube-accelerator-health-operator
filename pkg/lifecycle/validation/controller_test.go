package validation

import (
	"context"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testBuilder builds a ValidationTest with one kind of template.
type testBuilder func(name string, opts ...testOption) *v1alpha1.ValidationTest

var _ = Describe("ValidationRequest controller", func() {
	Context("group construction", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		DescribeTable("request for one node and one test",
			func(ctx SpecContext, newTest testBuilder, r report, result v1alpha1.ValidationResult) {
				h := newHarness(ctx, newTest("basic"))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				grp := groupName("basic", 1)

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
						Attempts: []v1alpha1.AttemptStatus{h.attempt("basic", attemptObjectName(vrName, grp, 1),
							v1alpha1.ValidationPhaseSucceeded, "")},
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
		It("runs one test runner resource on all the nodes of the request, such as a rack, when the test supports "+
			"batches", func(ctx SpecContext) {
			h := newHarness(ctx, runnerTest("basic", withBatchMinimum(2, v1alpha1.BatchFailurePolicyFail)))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
			grp := groupName("basic", 1)

			h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)

			runs := listOf(testRunGVK)
			Expect(env.Client.List(ctx, runs, client.InNamespace(h.namespace))).To(Succeed())
			Expect(runs.Items).To(HaveLen(1))
			Expect(runs.Items[0].Object["spec"]).To(HaveKeyWithValue("nodes", []any{node1, node2}))

			vr := h.run(ctx, vrName, h.finishing(report{exitCode: 0, message: "passed"}))

			Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
				Phase: v1alpha1.ValidationPhaseSucceeded,
				TestGroups: []v1alpha1.TestGroupStatus{{
					Name:  grp,
					Tests: []string{"basic"},
					Nodes: []string{node1, node2},
					Phase: v1alpha1.ValidationPhaseSucceeded,
					Attempts: []v1alpha1.AttemptStatus{h.attempt("basic", attemptObjectName(vrName, grp, 1),
						v1alpha1.ValidationPhaseSucceeded, "")},
				}},
				Results: []v1alpha1.ValidationResult{
					{Target: node1, Test: "basic", Outcome: v1alpha1.ValidationOutcomePassed, Message: "passed"},
					{Target: node2, Test: "basic", Outcome: v1alpha1.ValidationOutcomePassed, Message: "passed"},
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

		It("fails each test that it cannot run, with no attempt and a result that says why", func(ctx SpecContext) {
			h := newHarness(ctx, &v1alpha1.ValidationTest{ObjectMeta: metav1.ObjectMeta{Name: "plugin-test"},
				Spec: v1alpha1.ValidationTestSpec{Plugin: "example.com/knowledge"}})
			vrName, nodeName, missing := h.name("vr"), h.name("node"), h.name("missing")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, missing, "plugin-test")

			vr := h.run(ctx, vrName)

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
			Expect(vr.Status.TestGroups).To(HaveEach(And(HaveField("Phase", v1alpha1.ValidationPhaseFailed),
				HaveField("Attempts", BeEmpty()))))
			Expect(vr.Status.Results).To(ConsistOf(
				v1alpha1.ValidationResult{Target: nodeName, Test: missing, Outcome: v1alpha1.ValidationOutcomeUnknown,
					Message: "no ValidationTest " + missing + " was in the test files when the controller-manager " +
						"started"},
				v1alpha1.ValidationResult{Target: nodeName, Test: "plugin-test",
					Outcome: v1alpha1.ValidationOutcomeUnknown, Message: "the test needs the plugin " +
						"example.com/knowledge, and the lifecycle controller calls no plugin yet"},
			))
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
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName("basic", 1)))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase fails immediately when the batch minimum is not met and BatchFailurePolicyFail is fail
		It("fails immediately, with one group of all the nodes, when the batch minimum is not met and "+
			"BatchFailurePolicyFail is fail", func(ctx SpecContext) {
			h := newHarness(ctx, runnerTest("basic", withBatchMinimum(3, v1alpha1.BatchFailurePolicyFail)))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

			vr := h.run(ctx, vrName)

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
			Expect(vr.Status.TestGroups).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName("basic", 1)))
			Expect(vr.Status.TestGroups[0].Nodes).To(ConsistOf(node1, node2))
			Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
			Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).
				To(Equal(v1alpha1.ValidationFailureBatchMinimumNotMet))

			message := "the test needs 3 nodes in a run, and the request has 2"
			Expect(vr.Status.Results).To(ConsistOf(
				v1alpha1.ValidationResult{Target: node1, Test: "basic", Outcome: v1alpha1.ValidationOutcomeUnknown,
					Message: message},
				v1alpha1.ValidationResult{Target: node2, Test: "basic", Outcome: v1alpha1.ValidationOutcomeUnknown,
					Message: message},
			))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore
		It("skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore",
			func(ctx SpecContext) {
				h := newHarness(ctx, runnerTest("basic", withBatchMinimum(2, v1alpha1.BatchFailurePolicyIgnore)))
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
				runnerTest("test-b", withBatchMinimum(2, v1alpha1.BatchFailurePolicyIgnore)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "test-a", "test-b")

			vr := h.run(ctx, vrName, h.finishing(passed))

			Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.TestGroups).To(HaveLen(1))
			Expect(vr.Status.TestGroups[0].Name).To(Equal(groupName("test-a", 1)))
			Expect(vr.Status.TestGroups[0].Tests).To(Equal([]string{"test-a"}))
			Expect(vr.Status.TestGroups[0].Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(vr.Status.Skipped).NotTo(BeNil())
			Expect(vr.Status.Skipped.Tests).To(ConsistOf("test-b"))
		})
	})

	Context("running phase", func() {
		It("passes again on a request with a running test after the check period, or at the timeout of the test "+
			"when that comes first, because it watches no test resource", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("slow"), jobTest("quick", withTimeout(20*time.Second)))
			slow, quick := h.name("vr-slow"), h.name("vr-quick")
			slowNode, quickNode := h.name("node-slow"), h.name("node-quick")
			h.createNodes(ctx, slowNode, quickNode)
			h.createRequest(ctx, slow, []string{slowNode}, "slow")
			h.createRequest(ctx, quick, []string{quickNode}, "quick")

			h.passUntil(ctx, slow, v1alpha1.ValidationPhaseRunning, maxPasses)
			h.passUntil(ctx, quick, v1alpha1.ValidationPhaseRunning, maxPasses)
			h.sync(ctx)

			result, err := h.r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: slow}})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(Equal(passCheckPeriod), "the test with the timeout of 30 minutes runs")

			result, err = h.r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: quick}})
			Expect(err).NotTo(HaveOccurred())
			Expect(result.RequeueAfter).To(And(BeNumerically(">", 0), BeNumerically("<=", 20*time.Second)),
				"the test with the timeout of 20 seconds runs")
		})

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

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group after another group fails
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
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase runs groups concurrently when MaxConcurrentGroups is greater than 1 and groups have no node overlap
		It("allows a currently running group to finish when another group fails", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
			h.createNodes(ctx, node1, node2)
			h.createRequest(ctx, vrName, []string{node1, node2}, "basic")

			vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
			Expect(countPhases(vr)).To(Equal(map[v1alpha1.ValidationPhase]int{v1alpha1.ValidationPhaseRunning: 2}),
				"the groups of two nodes run at the same time")

			h.finish(ctx, "basic", lastObject(group(vr, "basic", node1)), failed)
			vr = h.passes(ctx, vrName, 1)
			Expect(group(vr, "basic", node2).Phase).To(Equal(v1alpha1.ValidationPhaseRunning))

			h.finishRunning(ctx, vr, passed)
			vr = h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseFailed, 10)
			Expect(group(vr, "basic", node2).Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase fails a pending group without starting it when its nodes are deleted below the batch minimum with BatchFailurePolicyFail is set to fail
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase succeeds a pending group without starting it when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set to ignore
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
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures deletes the failed attempt's provider resource before starting the retry
		It("does not start a pending group until the previous attempt's provider resource is deleted",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withRetries(1)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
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

				h.holdDeletions = false
				h.collectGarbage(ctx)

				finalVR := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, 5)
				Expect(finalVR.Status.TestGroups[0].Attempts).To(HaveLen(2))
			})
	})

	Context("group failures", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures marks the request as failed when no retries configured
		DescribeTable("marks the request as failed when no retries configured",
			func(ctx SpecContext, newTest func(name string) *v1alpha1.ValidationTest, r report,
				result v1alpha1.ValidationResult) {
				h := newHarness(ctx, newTest("basic"))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				grp := groupName("basic", 1)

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
						Attempts: []v1alpha1.AttemptStatus{h.attempt("basic", attemptObjectName(vrName, grp, 1),
							v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationFailureTestFailed)},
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
			grp := groupName("basic", 1)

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
						h.attempt("basic", attemptObjectName(vrName, grp, 1), v1alpha1.ValidationPhaseFailed,
							v1alpha1.ValidationFailureTestFailed),
						h.attempt("basic", attemptObjectName(vrName, grp, 2), v1alpha1.ValidationPhaseFailed,
							v1alpha1.ValidationFailureTestFailed),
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
			grp := groupName("basic", 1)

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
						h.attempt("basic", attemptObjectName(vrName, grp, 1), v1alpha1.ValidationPhaseFailed,
							v1alpha1.ValidationFailureTestFailed),
						h.attempt("basic", attemptObjectName(vrName, grp, 2), v1alpha1.ValidationPhaseSucceeded, ""),
					},
				}},
				Results: []v1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: v1alpha1.ValidationOutcomePassed,
				}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures treats an externally deleted provider resource as a test failure
		It("treats an externally deleted provider resource as a test failure", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			objectName := attemptObjectName(vrName, groupName("basic", 1), 1)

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
		It("fails the group even with retries configured when a deleted node violates the batch minimum (non-retryable)",
			func(ctx SpecContext) {
				h := newHarness(ctx, runnerTest("basic", withRetries(2),
					withBatchMinimum(2, v1alpha1.BatchFailurePolicyFail)))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
				grp := groupName("basic", 1)

				vr := h.run(ctx, vrName, func(ctx context.Context, _ *v1alpha1.ValidationRequest) {
					deleteNode(ctx, node2)
				})

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(vr.Status.TestGroups).To(Equal([]v1alpha1.TestGroupStatus{{
					Name:  grp,
					Tests: []string{"basic"},
					Nodes: []string{node1},
					Phase: v1alpha1.ValidationPhaseFailed,
					Attempts: []v1alpha1.AttemptStatus{withFailedNodes(h.attempt("basic",
						attemptObjectName(vrName, grp, 1), v1alpha1.ValidationPhaseFailed,
						v1alpha1.ValidationFailureNodeDeleted), node2)},
				}}))
				Expect(vr.Status.Skipped).To(Equal(&v1alpha1.SkippedStatus{Nodes: []string{node2}}))
				Expect(vr.Status.Results).To(Equal([]v1alpha1.ValidationResult{{Target: node1, Test: "basic",
					Outcome: v1alpha1.ValidationOutcomeUnknown, Message: "nodes of the run were deleted: " + node2}}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running fails the attempt with NodeDeleted and retries when a node is deleted but the batch minimum is still met
		It("retries the run on the remaining nodes when a deleted node leaves the batch minimum met",
			func(ctx SpecContext) {
				h := newHarness(ctx, runnerTest("basic", withRetries(1),
					withBatchMinimum(1, v1alpha1.BatchFailurePolicyFail)))
				vrName, node1, node2 := h.name("vr"), h.name("node1"), h.name("node2")
				h.createNodes(ctx, node1, node2)
				h.createRequest(ctx, vrName, []string{node1, node2}, "basic")
				grp := groupName("basic", 1)

				vr := h.run(ctx, vrName, func(ctx context.Context, _ *v1alpha1.ValidationRequest) {
					deleteNode(ctx, node2)
				}, func(ctx context.Context, vr *v1alpha1.ValidationRequest) {
					run, exists := h.object(ctx, "basic", lastObject(&vr.Status.TestGroups[0]))
					Expect(exists).To(BeTrue())
					Expect(run.Object["spec"]).To(HaveKeyWithValue("nodes", []any{node1}))
					h.finishRunning(ctx, vr, passed)
				})

				Expect(vr.Status).To(Equal(v1alpha1.ValidationRequestStatus{
					Phase: v1alpha1.ValidationPhaseSucceeded,
					TestGroups: []v1alpha1.TestGroupStatus{{
						Name:  grp,
						Tests: []string{"basic"},
						Nodes: []string{node1},
						Phase: v1alpha1.ValidationPhaseSucceeded,
						Attempts: []v1alpha1.AttemptStatus{
							withFailedNodes(h.attempt("basic", attemptObjectName(vrName, grp, 1),
								v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationFailureNodeDeleted), node2),
							h.attempt("basic", attemptObjectName(vrName, grp, 2), v1alpha1.ValidationPhaseSucceeded, ""),
						},
					}},
					Skipped: &v1alpha1.SkippedStatus{Nodes: []string{node2}},
					Results: []v1alpha1.ValidationResult{{Target: node1, Test: "basic",
						Outcome: v1alpha1.ValidationOutcomePassed}},
				}))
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

	})

	Context("request deletion", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller request deletion releases node annotations and removes the finalizer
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
				grp := groupName("basic", 1)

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

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: chart k8s-job-template.yaml renders a Job that the API server accepts and that tolerates every NoExecute taint
		DescribeTable("runs an example test on its node, with no retry, the deadline of the test, the priority class "+
			"of the request, and NoExecute tolerations",
			func(ctx SpecContext, testName string) {
				h := newHarness(ctx, exampleTest(ctx, testName))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				priorityClass := createPriorityClass(ctx, h.name("validation"))
				h.createRequestWith(ctx, vrName, []string{nodeName}, priorityClass, testName)

				vr := h.passUntil(ctx, vrName, v1alpha1.ValidationPhaseRunning, maxPasses)
				u, exists := h.object(ctx, testName, lastObject(&vr.Status.TestGroups[0]))
				Expect(exists).To(BeTrue(), "the API server accepts the resource of the run")

				t := h.testOf(testName)
				deadline := ptr.To(int64(t.spec.Timeout.Seconds()))

				var podSpec corev1.PodSpec

				switch t.kind {
				case kindJob:
					job := &batchv1.Job{}
					Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, job)).To(Succeed())
					Expect(job.Spec.BackoffLimit).To(Equal(ptr.To[int32](0)))
					Expect(job.Spec.ActiveDeadlineSeconds).To(Equal(deadline))
					Expect(job.Spec.TTLSecondsAfterFinished).To(BeNil())

					podSpec = job.Spec.Template.Spec
				case kindPod:
					pod := &corev1.Pod{}
					Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(u.Object, pod)).To(Succeed())
					Expect(pod.Spec.ActiveDeadlineSeconds).To(Equal(deadline))

					podSpec = pod.Spec
				case kindRunner:
					Fail("the example is not a Job or a Pod")
				}

				Expect(podSpec.NodeName).To(Equal(nodeName), "the pod is bound to its node, so the cordon taint "+
					"does not keep it off the node")
				Expect(podSpec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
				Expect(podSpec.PriorityClassName).To(Equal(priorityClass))

				for _, taint := range []corev1.Taint{
					{Key: "example.com/bringup", Value: "in-progress", Effect: corev1.TaintEffectNoExecute},
					{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoExecute},
				} {
					Expect(toleratesTaint(podSpec.Tolerations, taint)).To(BeTrue(), "taint %s=%s:%s", taint.Key,
						taint.Value, taint.Effect)
				}

				Expect(toleratesTaint(podSpec.Tolerations, corev1.Taint{
					Key: "example.com/bringup", Value: "in-progress", Effect: corev1.TaintEffectNoSchedule,
				})).To(BeFalse(), "the toleration does not widen to other effects")
			},
			Entry("the Job of dcgm-diag-test", "dcgm-diag-test"),
			Entry("the Pod of preflight-dcgm-diag", "preflight-dcgm-diag"),
		)

		It("fails the test group with no retry when the API server refuses a field of the test runner resource",
			func(ctx SpecContext) {
				vt := runnerTest("basic", withRetries(1))
				vt.Spec.Template.Raw = []byte(`{"apiVersion":"tests.example.com/v1alpha1","kind":"TestRun",` +
					`"spec":{"image":"test-image:latest","imagee":"test-image:latest"}}`)
				h := newHarness(ctx, vt)
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")
				objectName := attemptObjectName(vrName, groupName("basic", 1), 1)

				vr := h.run(ctx, vrName)

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseFailed))
				Expect(vr.Status.TestGroups).To(ConsistOf(And(
					HaveField("Phase", v1alpha1.ValidationPhaseFailed),
					HaveField("Attempts", Equal([]v1alpha1.AttemptStatus{h.attempt("basic", objectName,
						v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationFailureTestFailed)})))))
				Expect(vr.Status.Results).To(ConsistOf(And(HaveField("Target", nodeName),
					HaveField("Outcome", v1alpha1.ValidationOutcomeUnknown),
					HaveField("Message", ContainSubstring(`unknown field "spec.imagee"`)))))

				_, exists := h.object(ctx, "basic", objectName)
				Expect(exists).To(BeFalse(), "the API server created no resource")
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: TestGroupNameAndAttemptObjectName
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups_test.go: TestGroupNameAvoidsCollisions
		It("runs the tests of a request with a long name in resources with valid names, one for each test",
			func(ctx SpecContext) {
				prefix := strings.Repeat("t", 42)
				h := newHarness(ctx, jobTest(prefix+"-alpha"), jobTest(prefix+"-beta"))
				vrName, nodeName := h.name(strings.Repeat("v", 72)), h.name("node")
				h.createNodes(ctx, nodeName)
				h.createRequest(ctx, vrName, []string{nodeName}, prefix+"-alpha", prefix+"-beta")

				vr := h.run(ctx, vrName, h.finishing(passed))

				Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseSucceeded))
				Expect(vr.Status.TestGroups).To(HaveLen(2))

				objects := []string{lastObject(&vr.Status.TestGroups[0]), lastObject(&vr.Status.TestGroups[1])}
				for _, objectName := range objects {
					Expect(utilvalidation.IsDNS1123Label(objectName)).To(BeEmpty(), "the name %s", objectName)
				}

				Expect(objects[0]).NotTo(Equal(objects[1]), "tests whose names share a long start run in resources "+
					"of their own")
			})
	})

	Context("with the manager", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		It("runs a request to its end, and checks its running test each check period", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.startController(ctx, nil)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")
			grp := groupName("basic", 1)

			Eventually(func(g Gomega) {
				vr := get(ctx, vrName)
				g.Expect(vr.Status.Phase).To(Equal(v1alpha1.ValidationPhaseRunning))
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
						Attempts: []v1alpha1.AttemptStatus{h.attempt("basic", attemptObjectName(vrName, grp, 1),
							v1alpha1.ValidationPhaseSucceeded, "")},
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
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request fails
		It("starts a request that waits for its node when the request that runs on the node ends",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic"))
				nodeName, vrA, vrB := h.name("node"), h.name("vr-a"), h.name("vr-b")
				h.createNodes(ctx, nodeName)
				h.startController(ctx, nil)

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
					g.Expect(hasRunningAttempt(vr)).To(BeTrue())
					h.finishRunning(ctx, vr, passed)
				}).Should(Succeed())
				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrB).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhaseSucceeded))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt with TestTimeout
		It("fails the attempt with TestTimeout at the timeout of the test, before the next check period",
			func(ctx SpecContext) {
				h := newHarness(ctx, jobTest("basic", withTimeout(time.Second)))
				vrName, nodeName := h.name("vr"), h.name("node")
				h.createNodes(ctx, nodeName)
				h.startController(ctx, nil)
				h.createRequest(ctx, vrName, []string{nodeName}, "basic")

				Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
					Should(Equal(v1alpha1.ValidationPhaseFailed))

				vr := get(ctx, vrName)
				Expect(vr.Status.TestGroups[0].Attempts).To(HaveLen(1))
				Expect(vr.Status.TestGroups[0].Attempts[0].FailureReason).To(Equal(v1alpha1.ValidationFailureTestTimeout))
				Expect(vr.Status.Results).To(Equal([]v1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: v1alpha1.ValidationOutcomeFailed,
					Message: "the test did not finish in 1s",
				}}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running skips the test and marks the group successful when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set
		It("ends the run of a deleted node on the deletion of the Node", func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(v1alpha1.BatchFailurePolicyIgnore)))
			vrName, nodeName := h.name("vr"), h.name("node")
			h.createNodes(ctx, nodeName)
			h.startController(ctx, nil)
			h.createRequest(ctx, vrName, []string{nodeName}, "basic")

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
