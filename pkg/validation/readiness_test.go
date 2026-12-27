package validation

import (
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// readyLabel is the label that the criterion readyCriterion reads.
const readyLabel = "example.com/ready"

// rackLabel is a label of the Nodes of the specs, so that a Node has labels before it gets readyLabel.
const rackLabel = "example.com/rack"

// wakeTimeout is shorter than readiness.RecheckPeriod, so only an event can start a test in this time.
const wakeTimeout = 10 * time.Second

// readyCriterion is the criterion test-criterion: the Node has readyLabel.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: readyLabelCriteria
var readyCriterion = incidentv1alpha1.ReadinessCriterion{
	Name:       "test-criterion",
	Expression: "'" + readyLabel + "' in node.metadata.labels",
}

var _ = Describe("The readiness criteria of the ValidationRequests", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase stays pending until node readiness passes then transitions to running
	It("keep a NewNode request pending until its node meets them, and the update of the Node starts the test",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})
			harness.startController(ctx, loadCriteria(readyCriterion))
			harness.createRequestFor(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationTriggerNewNode,
				[]string{nodeName},
				"basic",
			)

			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				WithTimeout(wakeTimeout).
				Should(Equal(incidentv1alpha1.ValidationPhasePending))
			Consistently(func() []incidentv1alpha1.TestGroupStatus {
				return get(ctx, validationRequestName).Status.TestGroups
			}).Should(BeEmpty(), "the request waits for the criterion")

			setNodeLabel(ctx, nodeName, readyLabel, "true")

			Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).
				WithTimeout(wakeTimeout).
				Should(BeTrue(), "the update of the Node wakes the request before the fallback pass")
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase stays pending until a GPU ResourceSlice is published for the node in GPUCluster (DRA) mode
	It("keep a NewNode request of the example criteria pending until a GPU ResourceSlice of its node exists",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName := harness.name("vr")
			nodeName, otherNodeName := harness.name("node"), harness.name("other-node")
			harness.createNodes(ctx, nodeName, otherNodeName)

			exampleCriteria := loadCriteriaFile(filepath.Join("..", "..", "examples", "readinessconfiguration.yaml"))
			harness.startController(ctx, exampleCriteria)
			harness.createRequestFor(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationTriggerNewNode,
				[]string{nodeName},
				"basic",
			)

			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				WithTimeout(wakeTimeout).
				Should(Equal(incidentv1alpha1.ValidationPhasePending))

			createGPUResourceSlice(ctx, otherNodeName)
			Consistently(func() []incidentv1alpha1.TestGroupStatus {
				return get(ctx, validationRequestName).Status.TestGroups
			}).Should(BeEmpty(), "a GPU ResourceSlice of another node does not start the test")

			createGPUResourceSlice(ctx, nodeName)

			Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).
				WithTimeout(wakeTimeout).
				Should(BeTrue(), "the ResourceSlice wakes the request before the fallback pass")
		})

	It("keep a NewNode request of the example criteria pending while the quarantine cordons its node, and the "+
		"uncordon starts the test",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic"))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			harness.createNodes(ctx, nodeName)
			createGPUResourceSlice(ctx, nodeName)
			setNodeUnschedulable(ctx, nodeName, true)

			exampleCriteria := loadCriteriaFile(filepath.Join("..", "..", "examples", "readinessconfiguration.yaml"))
			harness.startController(ctx, exampleCriteria)
			harness.createRequestFor(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationTriggerNewNode,
				[]string{nodeName},
				"basic",
			)

			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				WithTimeout(wakeTimeout).
				Should(Equal(incidentv1alpha1.ValidationPhasePending))
			Consistently(func() []incidentv1alpha1.TestGroupStatus {
				return get(ctx, validationRequestName).Status.TestGroups
			}).Should(BeEmpty(), "the cordon keeps the request pending")

			setNodeUnschedulable(ctx, nodeName, false)

			Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).
				WithTimeout(wakeTimeout).
				Should(BeTrue(), "the uncordon wakes the request before the fallback pass")
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt and retries when a node readiness violation occurs while running and then succeeds after readiness recovers
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group with a node readiness failure
	It("fail the attempt of a node that no longer meets them, and the retry starts when the node meets them again",
		func(ctx SpecContext) {
			harness := newHarness(ctx, jobTest("basic", withRetries(1)))
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1", readyLabel: "true"})
			harness.startController(ctx, loadCriteria(readyCriterion))
			harness.createRequestFor(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationTriggerNewNode,
				[]string{nodeName},
				"basic",
			)

			Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).
				WithTimeout(wakeTimeout).
				Should(BeTrue())

			setNodeLabel(ctx, nodeName, readyLabel, "")

			Eventually(func(g Gomega) {
				testGroup := get(ctx, validationRequestName).Status.TestGroups[0]
				g.Expect(testGroup.Phase).To(Equal(incidentv1alpha1.ValidationPhasePending))
				g.Expect(testGroup.Attempts).To(HaveLen(1))
				g.Expect(testGroup.Attempts[0].FailureReason).To(Equal(incidentv1alpha1.ValidationFailureNodeReadinessViolation))
				g.Expect(testGroup.Attempts[0].FailedNodes).To(Equal([]string{nodeName}))
			}).
				WithTimeout(wakeTimeout).
				Should(Succeed())
			Consistently(func() []incidentv1alpha1.AttemptStatus {
				return get(ctx, validationRequestName).Status.TestGroups[0].Attempts
			}).Should(HaveLen(1), "the retry waits for the criterion")

			setNodeLabel(ctx, nodeName, readyLabel, "true")

			Eventually(func(g Gomega) {
				validationRequest := get(ctx, validationRequestName)
				g.Expect(hasRunningAttempt(validationRequest)).To(BeTrue())
				harness.finishRunning(ctx, validationRequest, passed)
			}).
				WithTimeout(wakeTimeout).
				Should(Succeed())
			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				WithTimeout(wakeTimeout).
				Should(Equal(incidentv1alpha1.ValidationPhaseSucceeded))
			Expect(get(ctx, validationRequestName).Status.TestGroups[0].Attempts).To(HaveLen(2))
		})

	It("do not apply to a request of another trigger", func(ctx SpecContext) {
		harness := newHarness(ctx, jobTest("basic"))
		validationRequestName, nodeName := harness.name("vr"), harness.name("node")
		createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})
		harness.startController(ctx, loadCriteria(readyCriterion))
		harness.createRequestFor(
			ctx,
			validationRequestName,
			incidentv1alpha1.ValidationTriggerRevalidation,
			[]string{nodeName},
			"basic",
		)

		Eventually(func() bool { return hasRunningAttempt(get(ctx, validationRequestName)) }).
			WithTimeout(wakeTimeout).
			Should(BeTrue())
	})

	DescribeTable("fail a NewNode request when a criterion reads a field outside the cache, with a result that names "+
		"the field, also before a skip of its test",
		func(ctx SpecContext, validationTest *incidentv1alpha1.ValidationTest) {
			harness := newHarness(ctx, validationTest)
			validationRequestName, nodeName := harness.name("vr"), harness.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})

			managedFieldsCriterion := incidentv1alpha1.ReadinessCriterion{
				Name:       "written-by-kubelet",
				Expression: "node.metadata.managedFields.exists(f, f.manager == 'kubelet')",
			}
			harness.startController(ctx, loadCriteria(managedFieldsCriterion))
			harness.createRequestFor(
				ctx,
				validationRequestName,
				incidentv1alpha1.ValidationTriggerNewNode,
				[]string{nodeName},
				"basic",
			)

			Eventually(func() incidentv1alpha1.ValidationPhase { return get(ctx, validationRequestName).Status.Phase }).
				WithTimeout(wakeTimeout).
				Should(Equal(incidentv1alpha1.ValidationPhaseFailed))
			Expect(get(ctx, validationRequestName).Status.Results).To(Equal([]incidentv1alpha1.ValidationResult{{
				Target:  nodeName,
				Test:    "basic",
				Outcome: incidentv1alpha1.ValidationOutcomeUnknown,
				Message: "the readiness criterion written-by-kubelet reads node.metadata.managedFields, a field " +
					"outside the cache",
			}}))
		},
		Entry("a test of one node", jobTest("basic")),
		Entry(
			"a test that needs two nodes, which the batch policy Ignore skips for one node",
			runnerTest("basic", withBatchMinimum(2, incidentv1alpha1.BatchFailurePolicyIgnore)),
		),
	)
})
