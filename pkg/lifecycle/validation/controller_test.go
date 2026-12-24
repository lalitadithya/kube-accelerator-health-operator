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
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// testBuilder builds a ValidationTest with one kind of template.
type testBuilder func(name string, opts ...testOption) *incidentv1alpha1.ValidationTest

var _ = Describe("ValidationRequest controller", func() {
	Context("group construction", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		DescribeTable("request for one node and one test",
			func(ctx SpecContext, newTest testBuilder, runReport report, result incidentv1alpha1.ValidationResult) {
				harness := newHarness(ctx, newTest("basic"))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				testGroupName := groupName("basic", 1)
				objectName := attemptObjectName(validationRequestName, testGroupName, 1)

				validationRequest := harness.run(ctx, validationRequestName, harness.finishing(runReport))

				result.Target, result.Test = nodeName, "basic"
				Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
					Phase: incidentv1alpha1.ValidationPhaseSucceeded,
					TestGroups: []incidentv1alpha1.TestGroupStatus{{
						Name:   testGroupName,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  incidentv1alpha1.ValidationPhaseSucceeded,
						Attempts: []incidentv1alpha1.AttemptStatus{
							harness.attempt("basic", objectName, incidentv1alpha1.ValidationPhaseSucceeded, ""),
						},
					}},
					Results: []incidentv1alpha1.ValidationResult{result},
				}))
			},
			Entry(
				"a Job, whose test container writes a result",
				testBuilder(jobTest),
				report{exitCode: 0, message: `{"metrics":{"busbw_gbps":420.5},"message":"passed"}`},
				incidentv1alpha1.ValidationResult{
					Outcome: incidentv1alpha1.ValidationOutcomePassed,
					Metrics: map[string]string{"busbw_gbps": "420.5"},
					Message: "passed",
				},
			),
			Entry(
				"a Pod, whose test container writes no result",
				testBuilder(podTest),
				passed,
				incidentv1alpha1.ValidationResult{Outcome: incidentv1alpha1.ValidationOutcomePassed},
			),
			Entry(
				"a test runner, which reports a message with its condition",
				testBuilder(runnerTest),
				report{exitCode: 0, message: "passed"},
				incidentv1alpha1.ValidationResult{Outcome: incidentv1alpha1.ValidationOutcomePassed, Message: "passed"},
			),
		)

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction batches multiple nodes into one group when node batching is true
		It("runs one test runner resource on all the nodes of the request, such as a rack, when the test supports batches",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic", withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyFail)))
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

				testGroupName := groupName("basic", 1)
				objectName := attemptObjectName(validationRequestName, testGroupName, 1)

				harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)

				runs := listOf(testRunGVK)
				Expect(env.Client.List(ctx, runs, client.InNamespace(harness.namespace))).To(Succeed())
				Expect(runs.Items).To(HaveLen(1))
				Expect(runs.Items[0].Object["spec"]).To(HaveKeyWithValue("nodes", []any{node1, node2}))

				passedWithMessage := report{exitCode: 0, message: "passed"}
				validationRequest := harness.run(ctx, validationRequestName, harness.finishing(passedWithMessage))

				Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
					Phase: incidentv1alpha1.ValidationPhaseSucceeded,
					TestGroups: []incidentv1alpha1.TestGroupStatus{{
						Name:  testGroupName,
						Tests: []string{"basic"},
						Nodes: []string{node1, node2},
						Phase: incidentv1alpha1.ValidationPhaseSucceeded,
						Attempts: []incidentv1alpha1.AttemptStatus{
							harness.attempt("basic", objectName, incidentv1alpha1.ValidationPhaseSucceeded, ""),
						},
					}},
					Results: []incidentv1alpha1.ValidationResult{
						{
							Target:  node1,
							Test:    "basic",
							Outcome: incidentv1alpha1.ValidationOutcomePassed,
							Message: "passed",
						},
						{
							Target:  node2,
							Test:    "basic",
							Outcome: incidentv1alpha1.ValidationOutcomePassed,
							Message: "passed",
						},
					},
				}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction produces four groups when both node batching and test batching are disabled
		It("produces four groups when both node batching and test batching are disabled", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
			harness.createNodes(ctx, node1, node2)
			harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "test-a", "test-b")

			validationRequest := harness.run(ctx, validationRequestName, harness.finishing(passed))

			Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(validationRequest.Status.TestGroups).To(HaveLen(4))

			for _, testGroup := range validationRequest.Status.TestGroups {
				Expect(testGroup.Tests).To(HaveLen(1))
				Expect(testGroup.Nodes).To(HaveLen(1))
				Expect(testGroup.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			}
		})

		It("fails each test that it cannot run, with no attempt and a result that says why", func(ctx SpecContext) {
			pluginTest := &incidentv1alpha1.ValidationTest{
				ObjectMeta: metav1.ObjectMeta{Name: "plugin-test"},
				Spec:       incidentv1alpha1.ValidationTestSpec{Plugin: "example.com/knowledge"},
			}
			harness := newHarness(ctx, pluginTest)
			validationRequestName, nodeName, missing := harness.name("vr"), harness.name("node"), harness.name("missing")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, missing, "plugin-test")

			validationRequest := harness.run(ctx, validationRequestName)

			Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
			Expect(validationRequest.Status.TestGroups).To(HaveEach(And(
				HaveField("Phase", incidentv1alpha1.ValidationPhaseFailed),
				HaveField("Attempts", BeEmpty()),
			)))
			Expect(validationRequest.Status.Results).To(ConsistOf(
				incidentv1alpha1.ValidationResult{
					Target:  nodeName,
					Test:    missing,
					Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
					Message: "no ValidationTest " + missing + " was in the test files when the controller-manager started",
				},
				incidentv1alpha1.ValidationResult{
					Target:  nodeName,
					Test:    "plugin-test",
					Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
					Message: "the test needs the plugin example.com/knowledge, and the lifecycle controller calls no " +
						"plugin yet",
				},
			))
		})
	})

	Context("pending phase", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase succeeds immediately when all nodes are deleted
		It("succeeds immediately when all nodes are deleted", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
			harness.createNodes(ctx, node1, node2)
			harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")
			deleteNode(ctx, node1)
			deleteNode(ctx, node2)

			validationRequest := harness.run(ctx, validationRequestName)

			Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
				Phase:   incidentv1alpha1.ValidationPhaseSucceeded,
				Skipped: &incidentv1alpha1.SkippedStatus{Nodes: []string{node1, node2}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips the deleted node and continues with the remaining node
		It("skips the deleted node and continues with the remaining node", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
			harness.createNodes(ctx, node1, node2)
			harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")
			deleteNode(ctx, node2)

			validationRequest := harness.run(ctx, validationRequestName, harness.finishing(passed))

			Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(validationRequest.Status.Skipped).NotTo(BeNil())
			Expect(validationRequest.Status.Skipped.Nodes).To(ConsistOf(node2))
			Expect(validationRequest.Status.TestGroups).To(HaveLen(1))
			Expect(validationRequest.Status.TestGroups[0].Nodes).To(Equal([]string{node1}))
			Expect(validationRequest.Status.TestGroups[0].Name).To(Equal(groupName("basic", 1)))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase fails immediately when the batch minimum is not met and BatchFailurePolicyFail is fail
		It("fails immediately, with one group of all the nodes, when the batch minimum is not met and "+
			"BatchFailurePolicyFail is fail",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic", withBatchMinimum(3, incidentv1alpha1.BatchFailurePolicyFail)))
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

				validationRequest := harness.run(ctx, validationRequestName)

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
				Expect(validationRequest.Status.TestGroups).To(HaveLen(1))
				Expect(validationRequest.Status.TestGroups[0].Name).To(Equal(groupName("basic", 1)))
				Expect(validationRequest.Status.TestGroups[0].Nodes).To(ConsistOf(node1, node2))
				Expect(validationRequest.Status.TestGroups[0].Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
				Expect(validationRequest.Status.TestGroups[0].Attempts[0].FailureReason).
					To(Equal(incidentv1alpha1.ValidationFailureBatchMinimumNotMet))

				message := "the test needs 3 nodes in a run, and the request has 2"
				Expect(validationRequest.Status.Results).To(ConsistOf(
					incidentv1alpha1.ValidationResult{
						Target:  node1,
						Test:    "basic",
						Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
						Message: message,
					},
					incidentv1alpha1.ValidationResult{
						Target:  node2,
						Test:    "basic",
						Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
						Message: message,
					},
				))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore
		It("skips the test and succeeds when the batch minimum is not met and BatchFailurePolicyIgnore is ignore",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic", withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyIgnore)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				validationRequest := harness.run(ctx, validationRequestName)

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
				Expect(validationRequest.Status.TestGroups).To(BeEmpty())
				Expect(validationRequest.Status.Skipped).NotTo(BeNil())
				Expect(validationRequest.Status.Skipped.Tests).To(ConsistOf("basic"))
			})

		It("skips the test of too few named nodes, and fails each node group target, which the controller does not "+
			"test yet",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest("basic", withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyIgnore)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)

				rack := &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNodeGroup, Match: "rack=rack-1"}
				created := &incidentv1alpha1.ValidationRequest{
					ObjectMeta: metav1.ObjectMeta{Name: validationRequestName},
					Spec: incidentv1alpha1.ValidationRequestSpec{
						Tests:   []string{"basic"},
						Targets: []incidentv1alpha1.ValidationTarget{{Name: nodeName}, {Selector: rack}},
					},
				}
				Expect(env.Client.Create(ctx, created)).To(Succeed())
				DeferCleanup(func(ctx context.Context) {
					Expect(client.IgnoreNotFound(env.Client.Delete(ctx, created))).To(Succeed())
				})

				validationRequest := harness.run(ctx, validationRequestName)

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
				Expect(validationRequest.Status.Skipped).To(HaveField("Tests", ConsistOf("basic")))
				Expect(validationRequest.Status.Results).To(ConsistOf(And(
					HaveField("Target", "rack=rack-1"),
					HaveField("Outcome", incidentv1alpha1.ValidationOutcomeUnknown),
					HaveField("Message", nodeGroupsUnsupported),
				)))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase skips one test and proceeds to running when only one test's batch minimum is met
		It("skips one test and proceeds to running when only one test's batch minimum is met", func(ctx SpecContext) {
			harness := newHarness(
				ctx,
				jobTest("test-a"),
				runnerTest("test-b", withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyIgnore)),
			)
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")

			validationRequest := harness.run(ctx, validationRequestName, harness.finishing(passed))

			Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(validationRequest.Status.TestGroups).To(HaveLen(1))
			Expect(validationRequest.Status.TestGroups[0].Name).To(Equal(groupName("test-a", 1)))
			Expect(validationRequest.Status.TestGroups[0].Tests).To(Equal([]string{"test-a"}))
			Expect(validationRequest.Status.TestGroups[0].Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(validationRequest.Status.Skipped).NotTo(BeNil())
			Expect(validationRequest.Status.Skipped.Tests).To(ConsistOf("test-b"))
		})
	})

	Context("running phase", func() {
		It("passes again on a request with a running test after the check period, or at the timeout of the test "+
			"when that comes first, because it watches no test object",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("slow"), jobTest("quick", withTimeout(20*time.Second)))
				slow, quick := harness.name("vr-slow"), harness.name("vr-quick")
				slowNode, quickNode := harness.name("node-slow"), harness.name("node-quick")
				harness.createNodes(ctx, slowNode, quickNode)
				harness.createRequest(ctx, slow, []string{slowNode}, "slow")
				harness.createRequest(ctx, quick, []string{quickNode}, "quick")

				harness.passUntil(ctx, slow, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
				harness.passUntil(ctx, quick, incidentv1alpha1.ValidationPhaseRunning, maxPasses)
				harness.sync(ctx)

				slowRequest := reconcile.Request{NamespacedName: types.NamespacedName{Name: slow}}
				quickRequest := reconcile.Request{NamespacedName: types.NamespacedName{Name: quick}}

				result, err := harness.reconciler.Reconcile(ctx, slowRequest)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(Equal(passCheckPeriod), "the test with the timeout of 30 minutes runs")

				result, err = harness.reconciler.Reconcile(ctx, quickRequest)
				Expect(err).NotTo(HaveOccurred())
				Expect(result.RequeueAfter).To(
					And(BeNumerically(">", 0), BeNumerically("<=", 20*time.Second)),
					"the test with the timeout of 20 seconds runs",
				)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase runs groups sequentially when they share a node
		It("runs groups sequentially when they share a node", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")

			validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
			Expect(validationRequest.Status.TestGroups).To(HaveLen(2))
			Expect(countPhases(validationRequest)).To(
				Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseRunning: 1,
					incidentv1alpha1.ValidationPhasePending: 1,
				}),
				"one group runs while the other waits for the shared node",
			)

			harness.finishRunning(ctx, validationRequest, passed)
			validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 10)
			Expect(countPhases(validationRequest)).To(
				Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseSucceeded: 1,
					incidentv1alpha1.ValidationPhaseRunning:   1,
				}),
				"the first group succeeded, and the second one runs",
			)

			harness.finishRunning(ctx, validationRequest, passed)
			validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded, 10)

			for _, testGroup := range validationRequest.Status.TestGroups {
				Expect(testGroup.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
				Expect(testGroup.Attempts).To(HaveLen(1))
			}
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a new pending group if another pending group still has existing retries
		It("does not start a new pending group if another pending group still has existing retries",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("test-a", withRetries(1)), jobTest("test-b", withRetries(1)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")
				harness.holdDeletions = true

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				Expect(validationRequest.Status.TestGroups).To(HaveLen(2))

				var runningGroupName, pendingGroupName, runningTest, runningObject string

				for _, testGroup := range validationRequest.Status.TestGroups {
					switch testGroup.Phase {
					case incidentv1alpha1.ValidationPhaseRunning:
						runningGroupName = testGroup.Name
						runningTest = testGroup.Tests[0]
						runningObject = testGroup.Attempts[0].ObjectName
					case incidentv1alpha1.ValidationPhasePending:
						pendingGroupName = testGroup.Name
						Expect(testGroup.Attempts).To(BeEmpty(), "the never-started group should have no attempts yet")
					case incidentv1alpha1.ValidationPhaseSucceeded, incidentv1alpha1.ValidationPhaseFailed:
					}
				}

				Expect(runningGroupName).NotTo(BeEmpty())
				Expect(pendingGroupName).NotTo(BeEmpty())

				harness.finish(ctx, runningTest, runningObject, failed)
				afterFailure := harness.passes(ctx, validationRequestName, 5)

				var retryOwedGroup, neverStartedGroup incidentv1alpha1.TestGroupStatus

				for _, testGroup := range afterFailure.Status.TestGroups {
					switch testGroup.Name {
					case runningGroupName:
						retryOwedGroup = testGroup
					case pendingGroupName:
						neverStartedGroup = testGroup
					}
				}

				Expect(retryOwedGroup.Phase).To(
					Equal(incidentv1alpha1.ValidationPhasePending),
					"the failed group should be pending",
				)
				Expect(retryOwedGroup.Attempts).To(HaveLen(1), "the failed group should not have retried yet")
				Expect(neverStartedGroup.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
				Expect(neverStartedGroup.Attempts).To(
					BeEmpty(),
					"should not start a new group if the failed group still has retries",
				)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group after another group fails
		It("does not start a pending group after another group fails", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("test-a"), jobTest("test-b"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "test-a", "test-b")

			validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
			harness.finishRunning(ctx, validationRequest, failed)
			validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseFailed, 10)

			var pendingGroups []incidentv1alpha1.TestGroupStatus

			for _, testGroup := range validationRequest.Status.TestGroups {
				if testGroup.Phase == incidentv1alpha1.ValidationPhasePending {
					pendingGroups = append(pendingGroups, testGroup)
				}
			}

			Expect(pendingGroups).To(HaveLen(1), "the second group should remain pending")
			Expect(pendingGroups[0].Attempts).To(BeEmpty())
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase allows a currently running group to finish when another group fails
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase runs groups concurrently when MaxConcurrentGroups is greater than 1 and groups have no node overlap
		It("allows a currently running group to finish when another group fails", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
			harness.createNodes(ctx, node1, node2)
			harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

			validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
			Expect(countPhases(validationRequest)).To(
				Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseRunning: 2,
				}),
				"the groups of two nodes run at the same time",
			)

			harness.finish(ctx, "basic", lastObject(group(validationRequest, "basic", node1)), failed)
			validationRequest = harness.passes(ctx, validationRequestName, 1)
			Expect(group(validationRequest, "basic", node2).Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))

			harness.finishRunning(ctx, validationRequest, passed)
			validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseFailed, 10)
			Expect(group(validationRequest, "basic", node2).Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase fails a pending group without starting it when its nodes are deleted below the batch minimum with BatchFailurePolicyFail is set to fail
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase succeeds a pending group without starting it when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set to ignore
		It("fails a pending group without starting it when its node is deleted below the batch minimum with "+
			"BatchFailurePolicyFail is set to fail",
			func(ctx SpecContext) {
				harness := newHarness(
					ctx,
					jobTest("test-a", withBatchFailurePolicy(incidentv1alpha1.BatchFailurePolicyIgnore)),
					jobTest("test-b"),
				)
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "test-a", "test-b")

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				Expect(countPhases(validationRequest)).To(Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseRunning: 2,
					incidentv1alpha1.ValidationPhasePending: 2,
				}))

				deleteNode(ctx, node2)
				harness.finish(ctx, "test-a", lastObject(group(validationRequest, "test-a", node1)), passed)

				validationRequest = harness.run(ctx, validationRequestName, harness.finishing(passed))

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))

				var noAttemptFailedGroups []string

				for _, testGroup := range validationRequest.Status.TestGroups {
					failedWithNoAttempt := testGroup.Phase == incidentv1alpha1.ValidationPhaseFailed && len(testGroup.Attempts) == 0
					if failedWithNoAttempt {
						noAttemptFailedGroups = append(noAttemptFailedGroups, testGroup.Target)
					}
				}

				Expect(noAttemptFailedGroups).To(Equal([]string{node2}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not mutate a VR that is already terminal
		It("does not mutate a VR that is already terminal", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
			harness.finishRunning(ctx, validationRequest, passed)
			validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded, 5)

			after := harness.passes(ctx, validationRequestName, 1)
			Expect(after.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(after.Status.CompletionTime).To(Equal(validationRequest.Status.CompletionTime))
			Expect(after.ResourceVersion).To(Equal(validationRequest.ResourceVersion))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group until the previous attempt's provider resource is deleted
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures deletes the failed attempt's provider resource before starting the retry
		It("does not start a pending group until the test object of the previous attempt is deleted",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("basic", withRetries(1)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")
				harness.holdDeletions = true

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				objectName := validationRequest.Status.TestGroups[0].Attempts[0].ObjectName
				harness.finish(ctx, "basic", objectName, failed)

				afterFirstPass := harness.passes(ctx, validationRequestName, 1)
				Expect(afterFirstPass.Status.TestGroups[0].Attempts).To(HaveLen(1))
				Expect(afterFirstPass.Status.TestGroups[0].Attempts[0].EndTime).NotTo(BeNil())

				stillWaiting := harness.passes(ctx, validationRequestName, 5)
				Expect(stillWaiting.Status.TestGroups[0].Attempts).To(HaveLen(1))

				job, exists := harness.object(ctx, "basic", objectName)
				Expect(exists).To(BeTrue())
				Expect(job.GetDeletionTimestamp()).NotTo(BeNil())

				harness.holdDeletions = false
				harness.collectGarbage(ctx)

				finalValidationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				Expect(finalValidationRequest.Status.TestGroups[0].Attempts).To(HaveLen(2))
			})
	})

	Context("group failures", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures marks the request as failed when no retries configured
		DescribeTable("marks the request as failed when no retries configured",
			func(
				ctx SpecContext,
				newTest func(name string) *incidentv1alpha1.ValidationTest,
				runReport report,
				result incidentv1alpha1.ValidationResult,
			) {
				harness := newHarness(ctx, newTest("basic"))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				testGroupName := groupName("basic", 1)
				objectName := attemptObjectName(validationRequestName, testGroupName, 1)

				validationRequest := harness.run(ctx, validationRequestName, harness.finishing(runReport))

				result.Target, result.Test = nodeName, "basic"
				Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
					Phase: incidentv1alpha1.ValidationPhaseFailed,
					TestGroups: []incidentv1alpha1.TestGroupStatus{{
						Name:   testGroupName,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  incidentv1alpha1.ValidationPhaseFailed,
						Attempts: []incidentv1alpha1.AttemptStatus{
							harness.attempt(
								"basic",
								objectName,
								incidentv1alpha1.ValidationPhaseFailed,
								incidentv1alpha1.ValidationFailureTestFailed,
							),
						},
					}},
					Results: []incidentv1alpha1.ValidationResult{result},
				}))
			},
			Entry(
				"a Job whose test container fails, with a result",
				func(name string) *incidentv1alpha1.ValidationTest { return jobTest(name) },
				report{
					exitCode: 1,
					message:  `{"errorCode":"XID_79","metrics":{"temperature_c":"91"},"message":"The GPU fell off the bus"}`,
				},
				incidentv1alpha1.ValidationResult{
					Outcome:   incidentv1alpha1.ValidationOutcomeFailed,
					ErrorCode: "XID_79",
					Metrics:   map[string]string{"temperature_c": "91"},
					Message:   "The GPU fell off the bus",
				},
			),
			Entry(
				"a Job whose test container cannot tell",
				func(name string) *incidentv1alpha1.ValidationTest { return jobTest(name) },
				report{exitCode: exitCodeUnknown, message: "no DCGM hostengine Service resolved"},
				incidentv1alpha1.ValidationResult{
					Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
					Message: "no DCGM hostengine Service resolved",
				},
			),
			Entry(
				"a Job whose result does not match passIf",
				func(name string) *incidentv1alpha1.ValidationTest {
					return jobTest(name, withPassIf("double(status.metrics.busbw_gbps) >= 400.0"))
				},
				report{exitCode: 0, message: `{"metrics":{"busbw_gbps":251.7}}`},
				incidentv1alpha1.ValidationResult{
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Metrics: map[string]string{"busbw_gbps": "251.7"},
					Message: "the result does not match passIf",
				},
			),
			Entry(
				"a Pod whose test container fails with no result",
				func(name string) *incidentv1alpha1.ValidationTest { return podTest(name) },
				failed,
				incidentv1alpha1.ValidationResult{
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Message: "the test container exited with code 1 (Error)",
				},
			),
			Entry(
				"a test runner whose run fails",
				func(name string) *incidentv1alpha1.ValidationTest { return runnerTest(name) },
				report{exitCode: 1, message: "The bus bandwidth is below the threshold"},
				incidentv1alpha1.ValidationResult{
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Message: "The bus bandwidth is below the threshold",
				},
			),
		)

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures retries and ultimately fails when all retries are exhausted
		It("retries and ultimately fails when all retries are exhausted", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic", withRetries(1)))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			testGroupName := groupName("basic", 1)
			firstObject := attemptObjectName(validationRequestName, testGroupName, 1)
			secondObject := attemptObjectName(validationRequestName, testGroupName, 2)

			validationRequest := harness.run(ctx, validationRequestName, harness.finishing(failed))

			Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
				Phase: incidentv1alpha1.ValidationPhaseFailed,
				TestGroups: []incidentv1alpha1.TestGroupStatus{{
					Name:   testGroupName,
					Target: nodeName,
					Tests:  []string{"basic"},
					Nodes:  []string{nodeName},
					Phase:  incidentv1alpha1.ValidationPhaseFailed,
					Attempts: []incidentv1alpha1.AttemptStatus{
						harness.attempt(
							"basic",
							firstObject,
							incidentv1alpha1.ValidationPhaseFailed,
							incidentv1alpha1.ValidationFailureTestFailed,
						),
						harness.attempt(
							"basic",
							secondObject,
							incidentv1alpha1.ValidationPhaseFailed,
							incidentv1alpha1.ValidationFailureTestFailed,
						),
					},
				}},
				Results: []incidentv1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Message: "the test container exited with code 1 (Error)",
				}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures succeeds after one retry when the first attempt fails and the second succeeds
		It("succeeds after one retry when the first attempt fails and the second succeeds", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic", withRetries(1)))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			testGroupName := groupName("basic", 1)
			firstObject := attemptObjectName(validationRequestName, testGroupName, 1)
			secondObject := attemptObjectName(validationRequestName, testGroupName, 2)

			validationRequest := harness.run(ctx, validationRequestName, harness.finishing(failed), harness.finishing(passed))

			Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
				Phase: incidentv1alpha1.ValidationPhaseSucceeded,
				TestGroups: []incidentv1alpha1.TestGroupStatus{{
					Name:   testGroupName,
					Target: nodeName,
					Tests:  []string{"basic"},
					Nodes:  []string{nodeName},
					Phase:  incidentv1alpha1.ValidationPhaseSucceeded,
					Attempts: []incidentv1alpha1.AttemptStatus{
						harness.attempt(
							"basic",
							firstObject,
							incidentv1alpha1.ValidationPhaseFailed,
							incidentv1alpha1.ValidationFailureTestFailed,
						),
						harness.attempt("basic", secondObject, incidentv1alpha1.ValidationPhaseSucceeded, ""),
					},
				}},
				Results: []incidentv1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: incidentv1alpha1.ValidationOutcomePassed,
				}},
			}))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures treats an externally deleted provider resource as a test failure
		It("treats an externally deleted test object as a test failure", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")
			objectName := attemptObjectName(validationRequestName, groupName("basic", 1), 1)

			deleteJob := func(ctx context.Context, _ *incidentv1alpha1.ValidationRequest) {
				job := &unstructured.Unstructured{}
				job.SetGroupVersionKind(jobGVK)
				job.SetNamespace(harness.namespace)
				job.SetName(objectName)

				err := env.Client.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
				Expect(client.IgnoreNotFound(err)).To(Succeed())
			}

			validationRequest := harness.run(ctx, validationRequestName, deleteJob)

			Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
			Expect(validationRequest.Status.TestGroups[0].Attempts[0].FailureReason).
				To(Equal(incidentv1alpha1.ValidationFailureTestFailed))
			Expect(validationRequest.Status.Results).To(Equal([]incidentv1alpha1.ValidationResult{{
				Target:  nodeName,
				Test:    "basic",
				Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
				Message: "Job " + objectName + " no longer exists",
			}}))
		})
	})

	Context("node deletion while running", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running fails the group even with retries configured when a deleted node violates the batch minimum (non-retryable)
		It("fails the group even with retries configured when a deleted node violates the batch minimum (non-retryable)",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest(
					"basic",
					withRetries(2),
					withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyFail),
				))
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

				testGroupName := groupName("basic", 1)
				objectName := attemptObjectName(validationRequestName, testGroupName, 1)

				deleteSecondNode := func(ctx context.Context, _ *incidentv1alpha1.ValidationRequest) {
					deleteNode(ctx, node2)
				}

				validationRequest := harness.run(ctx, validationRequestName, deleteSecondNode)

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
				Expect(validationRequest.Status.TestGroups).To(Equal([]incidentv1alpha1.TestGroupStatus{{
					Name:  testGroupName,
					Tests: []string{"basic"},
					Nodes: []string{node1},
					Phase: incidentv1alpha1.ValidationPhaseFailed,
					Attempts: []incidentv1alpha1.AttemptStatus{
						withFailedNodes(
							harness.attempt(
								"basic",
								objectName,
								incidentv1alpha1.ValidationPhaseFailed,
								incidentv1alpha1.ValidationFailureNodeDeleted,
							),
							node2,
						),
					},
				}}))
				Expect(validationRequest.Status.Skipped).To(Equal(&incidentv1alpha1.SkippedStatus{Nodes: []string{node2}}))
				Expect(validationRequest.Status.Results).To(Equal([]incidentv1alpha1.ValidationResult{{
					Target:  node1,
					Test:    "basic",
					Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
					Message: "nodes of the run were deleted: " + node2,
				}}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running fails the attempt with NodeDeleted and retries when a node is deleted but the batch minimum is still met
		It("retries the run on the remaining nodes when a deleted node leaves the batch minimum met",
			func(ctx SpecContext) {
				harness := newHarness(ctx, runnerTest(
					"basic",
					withRetries(1),
					withBatchMinimum(1, incidentv1alpha1.BatchFailurePolicyFail),
				))
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

				testGroupName := groupName("basic", 1)
				firstObject := attemptObjectName(validationRequestName, testGroupName, 1)
				secondObject := attemptObjectName(validationRequestName, testGroupName, 2)

				deleteSecondNode := func(ctx context.Context, _ *incidentv1alpha1.ValidationRequest) {
					deleteNode(ctx, node2)
				}
				finishOnFirstNode := func(ctx context.Context, validationRequest *incidentv1alpha1.ValidationRequest) {
					run, exists := harness.object(ctx, "basic", lastObject(&validationRequest.Status.TestGroups[0]))
					Expect(exists).To(BeTrue())
					Expect(run.Object["spec"]).To(HaveKeyWithValue("nodes", []any{node1}))
					harness.finishRunning(ctx, validationRequest, passed)
				}

				validationRequest := harness.run(ctx, validationRequestName, deleteSecondNode, finishOnFirstNode)

				Expect(validationRequest.Status).To(Equal(incidentv1alpha1.ValidationRequestStatus{
					Phase: incidentv1alpha1.ValidationPhaseSucceeded,
					TestGroups: []incidentv1alpha1.TestGroupStatus{{
						Name:  testGroupName,
						Tests: []string{"basic"},
						Nodes: []string{node1},
						Phase: incidentv1alpha1.ValidationPhaseSucceeded,
						Attempts: []incidentv1alpha1.AttemptStatus{
							withFailedNodes(
								harness.attempt(
									"basic",
									firstObject,
									incidentv1alpha1.ValidationPhaseFailed,
									incidentv1alpha1.ValidationFailureNodeDeleted,
								),
								node2,
							),
							harness.attempt("basic", secondObject, incidentv1alpha1.ValidationPhaseSucceeded, ""),
						},
					}},
					Skipped: &incidentv1alpha1.SkippedStatus{Nodes: []string{node2}},
					Results: []incidentv1alpha1.ValidationResult{{
						Target:  node1,
						Test:    "basic",
						Outcome: incidentv1alpha1.ValidationOutcomePassed,
					}},
				}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running marks the request as successful when all nodes are deleted during running despite a failed group
		It("marks the request as successful when all nodes are deleted during running despite a failed group",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(incidentv1alpha1.BatchFailurePolicyFail)))
				validationRequestName, node1, node2 := harness.name("vr"), harness.name("node1"), harness.name("node2")
				harness.createNodes(ctx, node1, node2)
				harness.createRequest(ctx, validationRequestName, []string{node1, node2}, "basic")

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				Expect(countPhases(validationRequest)).To(Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseRunning: 2,
				}))

				deleteNode(ctx, node1)
				deleteNode(ctx, node2)
				finalValidationRequest := harness.passUntil(
					ctx,
					validationRequestName,
					incidentv1alpha1.ValidationPhaseSucceeded,
					15,
				)

				Expect(countPhases(finalValidationRequest)).To(Equal(map[incidentv1alpha1.ValidationPhase]int{
					incidentv1alpha1.ValidationPhaseFailed: 2,
				}))
			})
	})

	Context("multiple requests", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests runs two requests concurrently when there's no node overlap
		It("runs two requests concurrently when there's no node overlap", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			nodeA, nodeB := harness.name("node-a"), harness.name("node-b")
			validationRequestNameA, validationRequestNameB := harness.name("vr-a"), harness.name("vr-b")
			harness.createNodes(ctx, nodeA, nodeB)
			harness.createRequest(ctx, validationRequestNameA, []string{nodeA}, "basic")
			harness.createRequest(ctx, validationRequestNameB, []string{nodeB}, "basic")

			runningA := harness.passUntil(ctx, validationRequestNameA, incidentv1alpha1.ValidationPhaseRunning, 5)
			runningB := harness.passUntil(ctx, validationRequestNameB, incidentv1alpha1.ValidationPhaseRunning, 5)

			harness.finishRunning(ctx, runningA, passed)
			harness.finishRunning(ctx, runningB, passed)

			harness.passUntil(ctx, validationRequestNameA, incidentv1alpha1.ValidationPhaseSucceeded, 10)
			harness.passUntil(ctx, validationRequestNameB, incidentv1alpha1.ValidationPhaseSucceeded, 10)
		})
	})

	Context("request deletion", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller request deletion releases node annotations and removes the finalizer
		It("releases the node of a deleted running request, which has no finalizer", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			nodeName := harness.name("node")
			validationRequestNameA, validationRequestNameB := harness.name("vr-a"), harness.name("vr-b")
			harness.createNodes(ctx, nodeName)
			harness.createRequest(ctx, validationRequestNameA, []string{nodeName}, "basic")
			harness.createRequest(ctx, validationRequestNameB, []string{nodeName}, "basic")

			runningA := harness.passUntil(ctx, validationRequestNameA, incidentv1alpha1.ValidationPhaseRunning, 5)
			Expect(harness.passes(ctx, validationRequestNameB, 1).Status.Phase).
				To(Equal(incidentv1alpha1.ValidationPhasePending))

			Expect(env.Client.Delete(ctx, runningA)).To(Succeed())
			Expect(get(ctx, validationRequestNameA).Name).To(BeEmpty(), "the request has no finalizer")
			Expect(harness.pass(ctx, validationRequestNameA)).To(Succeed())

			job, exists := harness.object(ctx, "basic", lastObject(&runningA.Status.TestGroups[0]))
			Expect(exists).To(BeTrue())
			Expect(metav1.IsControlledBy(job, runningA)).To(
				BeTrue(),
				"the garbage collector deletes the test object with its request",
			)

			harness.passUntil(ctx, validationRequestNameB, incidentv1alpha1.ValidationPhaseRunning, 5)
		})
	})

	Context("status writes", func() {
		It("applies the status with its field manager, and keeps the conditions of a test group that the plugin sets",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("basic"))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)

				validationRequest.Status.TestGroups[0].Conditions = []metav1.Condition{{
					Type:               incidentv1alpha1.ConditionEnvironmentReady,
					Status:             metav1.ConditionTrue,
					Reason:             "Prepared",
					Message:            "set by the plugin",
					LastTransitionTime: metav1.Now(),
				}}
				Expect(env.Client.Status().Update(ctx, validationRequest)).To(Succeed())

				harness.finishRunning(ctx, validationRequest, passed)
				validationRequest = harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseSucceeded, 5)

				Expect(validationRequest.Status.TestGroups[0].Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
				Expect(validationRequest.Status.TestGroups[0].Conditions).To(ConsistOf(
					HaveField("Type", incidentv1alpha1.ConditionEnvironmentReady),
				))
				Expect(validationRequest.ManagedFields).To(ContainElement(And(
					HaveField("Manager", Name),
					HaveField("Operation", metav1.ManagedFieldsOperationApply),
					HaveField("Subresource", "status"),
				)))
			})
	})

	Context("test objects", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller scheduling gate renders all template context fields into the provider resource
		It("renders the template, the nodes of the group, and the identity into the test runner resource",
			func(ctx SpecContext) {
				validationTest := runnerTest("basic")
				validationTest.Spec.Template.Raw = []byte(`{"apiVersion":"tests.example.com/v1alpha1","kind":"TestRun",` +
					`"metadata":{"labels":{"app.kubernetes.io/name":"nccl-all-reduce"}},` +
					`"spec":{"image":"test-image:latest","command":["bash","-c","echo hello"],` +
					`"env":[{"name":"ENV_KEY","value":"env-val"}],` +
					`"thresholds":{"bandwidthGBps":"150","goodputRatio":"0.9"}}}`)
				validationTest.Spec.NodesPath = "spec.target.nodeNames"
				harness := newHarness(ctx, validationTest)
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				testGroupName := groupName("basic", 1)

				validationRequest := harness.passUntil(ctx, validationRequestName, incidentv1alpha1.ValidationPhaseRunning, 5)
				Expect(validationRequest.Status.TestGroups).To(HaveLen(1))
				objectName := validationRequest.Status.TestGroups[0].Attempts[0].ObjectName
				Expect(objectName).To(Equal(attemptObjectName(validationRequestName, testGroupName, 1)))

				testObject, exists := harness.object(ctx, "basic", objectName)
				Expect(exists).To(BeTrue())
				Expect(testObject.GetNamespace()).To(Equal(harness.namespace))
				Expect(testObject.GetLabels()).To(Equal(map[string]string{"app.kubernetes.io/name": "nccl-all-reduce"}))
				Expect(testObject.GetOwnerReferences()).To(Equal([]metav1.OwnerReference{{
					APIVersion:         incidentv1alpha1.GroupVersion.String(),
					Kind:               "ValidationRequest",
					Name:               validationRequestName,
					UID:                validationRequest.UID,
					Controller:         ptr.To(true),
					BlockOwnerDeletion: ptr.To(false),
				}}))
				Expect(testObject.Object["spec"]).To(Equal(map[string]any{
					"image":      "test-image:latest",
					"command":    []any{"bash", "-c", "echo hello"},
					"env":        []any{map[string]any{"name": "ENV_KEY", "value": "env-val"}},
					"thresholds": map[string]any{"bandwidthGBps": "150", "goodputRatio": "0.9"},
					"target":     map[string]any{"nodeNames": []any{nodeName}},
				}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: chart k8s-job-template.yaml renders a Job that the API server accepts and that tolerates every NoExecute taint
		DescribeTable("runs an example test on its node, with no retry, the deadline of the test, the priority class "+
			"of the request, NoExecute tolerations, and the label that keeps the drain away from its pods",
			func(ctx SpecContext, testName string) {
				harness := newHarness(ctx, exampleTest(ctx, testName))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				priorityClass := createPriorityClass(ctx, harness.name("validation"))
				harness.createRequestWith(ctx, validationRequestName, []string{nodeName}, priorityClass, testName)

				validationRequest := harness.passUntil(
					ctx,
					validationRequestName,
					incidentv1alpha1.ValidationPhaseRunning,
					maxPasses,
				)
				testObject, exists := harness.object(ctx, testName, lastObject(&validationRequest.Status.TestGroups[0]))
				Expect(exists).To(BeTrue(), "the API server accepts the resource of the run")

				validationTest := harness.testOf(testName)
				deadline := ptr.To(int64(validationTest.spec.Timeout.Seconds()))

				var (
					podSpec   corev1.PodSpec
					podLabels map[string]string
				)

				switch validationTest.kind {
				case kindJob:
					job := &batchv1.Job{}
					Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, job)).To(Succeed())
					Expect(job.Spec.BackoffLimit).To(Equal(ptr.To[int32](0)))
					Expect(job.Spec.ActiveDeadlineSeconds).To(Equal(deadline))
					Expect(job.Spec.TTLSecondsAfterFinished).To(BeNil())
					Expect(job.Labels).To(HaveKeyWithValue(incidentv1alpha1.ValidationTestLabel, "true"))

					podSpec, podLabels = job.Spec.Template.Spec, job.Spec.Template.Labels
				case kindPod:
					pod := &corev1.Pod{}
					Expect(runtime.DefaultUnstructuredConverter.FromUnstructured(testObject.Object, pod)).To(Succeed())
					Expect(pod.Spec.ActiveDeadlineSeconds).To(Equal(deadline))

					podSpec, podLabels = pod.Spec, pod.Labels
				case kindRunner:
					Fail("the example is not a Job or a Pod")
				}

				Expect(podLabels).To(
					HaveKeyWithValue(incidentv1alpha1.ValidationTestLabel, "true"),
					"the drain leaves the pod that verifies the recovery",
				)

				Expect(podSpec.NodeName).To(Equal(nodeName), "the pod is bound to its node, so the cordon taint "+
					"does not keep it off the node")
				Expect(podSpec.RestartPolicy).To(Equal(corev1.RestartPolicyNever))
				Expect(podSpec.PriorityClassName).To(Equal(priorityClass))

				for _, taint := range []corev1.Taint{
					{
						Key:    "example.com/bringup",
						Value:  "in-progress",
						Effect: corev1.TaintEffectNoExecute,
					},
					{Key: "example.com/maintenance", Effect: corev1.TaintEffectNoExecute},
				} {
					Expect(toleratesTaint(podSpec.Tolerations, taint)).To(
						BeTrue(),
						"taint %s=%s:%s",
						taint.Key,
						taint.Value,
						taint.Effect,
					)
				}

				noScheduleTaint := corev1.Taint{
					Key:    "example.com/bringup",
					Value:  "in-progress",
					Effect: corev1.TaintEffectNoSchedule,
				}
				Expect(toleratesTaint(podSpec.Tolerations, noScheduleTaint)).To(
					BeFalse(),
					"the toleration does not widen to other effects",
				)
			},
			Entry("the Job of dcgm-diag-test", "dcgm-diag-test"),
			Entry("the Pod of preflight-dcgm-diag", "preflight-dcgm-diag"),
		)

		DescribeTable("gives a run of a test whose timeout has a part of a second the next whole second as its deadline",
			func(ctx SpecContext, newTest testBuilder) {
				harness := newHarness(ctx, newTest("fraction", withTimeout(1500*time.Millisecond)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "fraction")

				validationRequest := harness.passUntil(
					ctx,
					validationRequestName,
					incidentv1alpha1.ValidationPhaseRunning,
					maxPasses,
				)
				testObject, exists := harness.object(ctx, "fraction", lastObject(&validationRequest.Status.TestGroups[0]))
				Expect(exists).To(BeTrue())

				deadline, found, err := unstructured.NestedInt64(testObject.Object, "spec", "activeDeadlineSeconds")
				Expect(err).NotTo(HaveOccurred())
				Expect(found).To(BeTrue())
				Expect(deadline).To(BeEquivalentTo(2), "a run of a test with a timeout of 1.5 seconds")
			},
			Entry("the Job of a test", testBuilder(jobTest)),
			Entry("the Pod of a test", testBuilder(podTest)),
		)

		It("fails the test group with no retry when the API server refuses a field of the test runner resource",
			func(ctx SpecContext) {
				validationTest := runnerTest("basic", withRetries(1))
				validationTest.Spec.Template.Raw = []byte(`{"apiVersion":"tests.example.com/v1alpha1","kind":"TestRun",` +
					`"spec":{"image":"test-image:latest","imagee":"test-image:latest"}}`)
				harness := newHarness(ctx, validationTest)
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")
				objectName := attemptObjectName(validationRequestName, groupName("basic", 1), 1)

				validationRequest := harness.run(ctx, validationRequestName)

				failedAttempt := harness.attempt(
					"basic",
					objectName,
					incidentv1alpha1.ValidationPhaseFailed,
					incidentv1alpha1.ValidationFailureTestFailed,
				)

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseFailed))
				Expect(validationRequest.Status.TestGroups).To(ConsistOf(And(
					HaveField("Phase", incidentv1alpha1.ValidationPhaseFailed),
					HaveField("Attempts", Equal([]incidentv1alpha1.AttemptStatus{failedAttempt})),
				)))
				Expect(validationRequest.Status.Results).To(ConsistOf(And(
					HaveField("Target", nodeName),
					HaveField("Outcome", incidentv1alpha1.ValidationOutcomeUnknown),
					HaveField("Message", ContainSubstring(`unknown field "spec.imagee"`)),
				)))

				_, exists := harness.object(ctx, "basic", objectName)
				Expect(exists).To(BeFalse(), "the API server created no resource")
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_provider_test.go: TestGroupNameAndAttemptObjectName
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_groups_test.go: TestGroupNameAvoidsCollisions
		It("runs the tests of a request with a long name in test objects with valid names, one for each test",
			func(ctx SpecContext) {
				prefix := strings.Repeat("t", 42)
				harness := newHarness(ctx, jobTest(prefix+"-alpha"), jobTest(prefix+"-beta"))
				validationRequestName, nodeName := harness.name(strings.Repeat("v", 72)), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, prefix+"-alpha", prefix+"-beta")

				validationRequest := harness.run(ctx, validationRequestName, harness.finishing(passed))

				Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
				Expect(validationRequest.Status.TestGroups).To(HaveLen(2))

				objects := []string{
					lastObject(&validationRequest.Status.TestGroups[0]),
					lastObject(&validationRequest.Status.TestGroups[1]),
				}
				for _, objectName := range objects {
					Expect(validation.IsDNS1123Label(objectName)).To(BeEmpty(), "the name %s", objectName)
				}

				Expect(objects[0]).NotTo(Equal(objects[1]), "tests whose names share a long start run in test objects of their own")
			})
	})

	Context("with the manager", func() {
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group construction request for one node and one test
		It("runs a request to its end, and checks its running test each check period", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.startController(ctx, nil)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			testGroupName := groupName("basic", 1)
			objectName := attemptObjectName(validationRequestName, testGroupName, 1)

			Eventually(func(g Gomega) {
				validationRequest := get(ctx, validationRequestName)
				g.Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
				g.Expect(hasRunningAttempt(validationRequest)).To(BeTrue())
				harness.finishRunning(ctx, validationRequest, passed)
			}).Should(Succeed())

			Eventually(func(g Gomega) {
				g.Expect(normalized(get(ctx, validationRequestName).Status)).To(Equal(incidentv1alpha1.ValidationRequestStatus{
					Phase: incidentv1alpha1.ValidationPhaseSucceeded,
					TestGroups: []incidentv1alpha1.TestGroupStatus{{
						Name:   testGroupName,
						Target: nodeName,
						Tests:  []string{"basic"},
						Nodes:  []string{nodeName},
						Phase:  incidentv1alpha1.ValidationPhaseSucceeded,
						Attempts: []incidentv1alpha1.AttemptStatus{
							harness.attempt("basic", objectName, incidentv1alpha1.ValidationPhaseSucceeded, ""),
						},
					}},
					Results: []incidentv1alpha1.ValidationResult{{
						Target:  nodeName,
						Test:    "basic",
						Outcome: incidentv1alpha1.ValidationOutcomePassed,
					}},
				}))
			}).Should(Succeed())

			Eventually(func() bool {
				_, exists := harness.object(ctx, "basic", objectName)
				return exists
			}).Should(BeFalse(), "the controller deletes the Job of the finished attempt")
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request succeeds
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller multiple requests blocks a second request in pending from node overlap, unblocks when the first request fails
		It("starts a request that waits for its node when the request that runs on the node ends",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("basic"))
				nodeName := harness.name("node")
				validationRequestNameA, validationRequestNameB := harness.name("vr-a"), harness.name("vr-b")
				harness.createNodes(ctx, nodeName)
				harness.startController(ctx, nil)

				harness.createRequest(ctx, validationRequestNameA, []string{nodeName}, "basic")
				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestNameA).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhaseRunning))

				harness.createRequest(ctx, validationRequestNameB, []string{nodeName}, "basic")
				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestNameB).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhasePending))
				Consistently(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestNameB).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhasePending))

				harness.finishRunning(ctx, get(ctx, validationRequestNameA), passed)
				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestNameA).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

				Eventually(func(g Gomega) {
					validationRequest := get(ctx, validationRequestNameB)
					g.Expect(validationRequest.Status.Phase).To(Equal(incidentv1alpha1.ValidationPhaseRunning))
					g.Expect(hasRunningAttempt(validationRequest)).To(BeTrue())
					harness.finishRunning(ctx, validationRequest, passed)
				}).Should(Succeed())
				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestNameB).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt with TestTimeout
		It("fails the attempt with TestTimeout at the timeout of the test, before the next check period",
			func(ctx SpecContext) {
				harness := newHarness(ctx, jobTest("basic", withTimeout(time.Second)))
				validationRequestName, nodeName := harness.name("vr"), harness.name("node")
				harness.createNodes(ctx, nodeName)
				harness.startController(ctx, nil)
				harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

				Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
					Should(Equal(incidentv1alpha1.ValidationPhaseFailed))

				validationRequest := get(ctx, validationRequestName)
				Expect(validationRequest.Status.TestGroups[0].Attempts).To(HaveLen(1))
				Expect(validationRequest.Status.TestGroups[0].Attempts[0].FailureReason).
					To(Equal(incidentv1alpha1.ValidationFailureTestTimeout))
				Expect(validationRequest.Status.Results).To(Equal([]incidentv1alpha1.ValidationResult{{
					Target:  nodeName,
					Test:    "basic",
					Outcome: incidentv1alpha1.ValidationOutcomeFailed,
					Message: "the test did not finish in 1s",
				}}))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller node deletion while running skips the test and marks the group successful when a deleted node violates the batch minimum and BatchFailurePolicyIgnore is set
		It("ends the run of a deleted node on the deletion of the Node", func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic", withBatchFailurePolicy(incidentv1alpha1.BatchFailurePolicyIgnore)))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			harness.startController(ctx, nil)
			harness.createRequest(ctx, validationRequestName, []string{nodeName}, "basic")

			Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).Should(BeTrue())

			deleteNode(ctx, nodeName)

			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				Should(Equal(incidentv1alpha1.ValidationPhaseSucceeded))

			validationRequest := get(ctx, validationRequestName)
			Expect(validationRequest.Status.TestGroups[0].Attempts[0].FailureReason).
				To(Equal(incidentv1alpha1.ValidationFailureNodeDeleted))
			Expect(validationRequest.Status.Skipped).To(Equal(&incidentv1alpha1.SkippedStatus{
				Nodes: []string{nodeName},
				Tests: []string{"basic"},
			}))
		})
	})
})
