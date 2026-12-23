package validation

import (
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// readyLabel is the label that the criterion readyCriterion reads.
const readyLabel = "example.com/ready"

// rackLabel is a label of the Nodes of the specs, so that a Node has labels before it gets readyLabel.
const rackLabel = "example.com/rack"

// wakeTimeout is shorter than readiness.RecheckPeriod, so only an event can start a test in this time.
const wakeTimeout = 10 * time.Second

// readyCriterion is the criterion of NVSentinel test-criterion: the Node has readyLabel.
// NVSentinel: lifecycle-manager/internal/controller/validationrequest_readiness_test.go: readyLabelCriteria
var readyCriterion = v1alpha1.ReadinessCriterion{Name: "test-criterion",
	Expression: "'" + readyLabel + "' in node.metadata.labels"}

var _ = Describe("The readiness criteria of the ValidationRequests", func() {
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase stays pending until node readiness passes then transitions to running
	It("keep a NewNode request pending until its node meets them, and the update of the Node starts the test",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})
			h.startController(ctx, loadCriteria(readyCriterion))
			h.createRequestFor(ctx, vrName, v1alpha1.ValidationTriggerNewNode, []string{nodeName}, "basic")

			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				WithTimeout(wakeTimeout).Should(Equal(v1alpha1.ValidationPhasePending))
			Consistently(func() []v1alpha1.TestGroupStatus { return get(ctx, vrName).Status.TestGroups }).
				Should(BeEmpty(), "the request waits for the criterion")

			setNodeLabel(ctx, nodeName, readyLabel, "true")

			Eventually(func() bool { return hasRunningAttempt(get(ctx, vrName)) }).WithTimeout(wakeTimeout).
				Should(BeTrue(), "the update of the Node wakes the request before the fallback pass")
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller pending phase stays pending until a GPU ResourceSlice is published for the node in GPUCluster (DRA) mode
	It("keep a NewNode request of the example criteria pending until a GPU ResourceSlice of its node exists",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName, otherNodeName := h.name("vr"), h.name("node"), h.name("other-node")
			h.createNodes(ctx, nodeName, otherNodeName)
			h.startController(ctx, loadCriteriaFile(filepath.Join("..", "..", "..", "examples",
				"readinessconfiguration.yaml")))
			h.createRequestFor(ctx, vrName, v1alpha1.ValidationTriggerNewNode, []string{nodeName}, "basic")

			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				WithTimeout(wakeTimeout).Should(Equal(v1alpha1.ValidationPhasePending))

			createGPUResourceSlice(ctx, otherNodeName)
			Consistently(func() []v1alpha1.TestGroupStatus { return get(ctx, vrName).Status.TestGroups }).
				Should(BeEmpty(), "a GPU ResourceSlice of another node does not start the test")

			createGPUResourceSlice(ctx, nodeName)

			Eventually(func() bool { return hasRunningAttempt(get(ctx, vrName)) }).WithTimeout(wakeTimeout).
				Should(BeTrue(), "the ResourceSlice wakes the request before the fallback pass")
		})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller group failures failures fails the attempt and retries when a node readiness violation occurs while running and then succeeds after readiness recovers
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_controller_test.go: ValidationRequest Controller running phase does not start a pending group with a node readiness failure
	It("fail the attempt of a node that no longer meets them, and the retry starts when the node meets them again",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic", withRetries(1)))
			vrName, nodeName := h.name("vr"), h.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1", readyLabel: "true"})
			h.startController(ctx, loadCriteria(readyCriterion))
			h.createRequestFor(ctx, vrName, v1alpha1.ValidationTriggerNewNode, []string{nodeName}, "basic")

			Eventually(func() bool { return hasRunningAttempt(get(ctx, vrName)) }).WithTimeout(wakeTimeout).
				Should(BeTrue())

			setNodeLabel(ctx, nodeName, readyLabel, "")

			Eventually(func(g Gomega) {
				testGroup := get(ctx, vrName).Status.TestGroups[0]
				g.Expect(testGroup.Phase).To(Equal(v1alpha1.ValidationPhasePending))
				g.Expect(testGroup.Attempts).To(HaveLen(1))
				g.Expect(testGroup.Attempts[0].FailureReason).
					To(Equal(v1alpha1.ValidationFailureNodeReadinessViolation))
				g.Expect(testGroup.Attempts[0].FailedNodes).To(Equal([]string{nodeName}))
			}).WithTimeout(wakeTimeout).Should(Succeed())
			Consistently(func() []v1alpha1.AttemptStatus { return get(ctx, vrName).Status.TestGroups[0].Attempts }).
				Should(HaveLen(1), "the retry waits for the criterion")

			setNodeLabel(ctx, nodeName, readyLabel, "true")

			Eventually(func(g Gomega) {
				vr := get(ctx, vrName)
				g.Expect(hasRunningAttempt(vr)).To(BeTrue())
				h.finishRunning(ctx, vr, passed)
			}).WithTimeout(wakeTimeout).Should(Succeed())
			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				WithTimeout(wakeTimeout).Should(Equal(v1alpha1.ValidationPhaseSucceeded))
			Expect(get(ctx, vrName).Status.TestGroups[0].Attempts).To(HaveLen(2))
		})

	It("do not apply to a request of another trigger", func(ctx SpecContext) {
		h := newHarness(ctx, jobTest("basic"))
		vrName, nodeName := h.name("vr"), h.name("node")
		createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})
		h.startController(ctx, loadCriteria(readyCriterion))
		h.createRequestFor(ctx, vrName, v1alpha1.ValidationTriggerRevalidation, []string{nodeName}, "basic")

		Eventually(func() bool { return hasRunningAttempt(get(ctx, vrName)) }).WithTimeout(wakeTimeout).
			Should(BeTrue())
	})

	It("fail a NewNode request when a criterion reads a field outside the cache, with a result that names the field",
		func(ctx SpecContext) {
			h := newHarness(ctx, jobTest("basic"))
			vrName, nodeName := h.name("vr"), h.name("node")
			createNode(ctx, nodeName, map[string]string{rackLabel: "rack-1"})
			h.startController(ctx, loadCriteria(v1alpha1.ReadinessCriterion{Name: "written-by-kubelet",
				Expression: "node.metadata.managedFields.exists(f, f.manager == 'kubelet')"}))
			h.createRequestFor(ctx, vrName, v1alpha1.ValidationTriggerNewNode, []string{nodeName}, "basic")

			Eventually(func() v1alpha1.ValidationPhase { return get(ctx, vrName).Status.Phase }).
				WithTimeout(wakeTimeout).Should(Equal(v1alpha1.ValidationPhaseFailed))
			Expect(get(ctx, vrName).Status.Results).To(Equal([]v1alpha1.ValidationResult{{
				Target:  nodeName,
				Test:    "basic",
				Outcome: v1alpha1.ValidationOutcomeUnknown,
				Message: "the readiness criterion written-by-kubelet reads node.metadata.managedFields, a field " +
					"outside the cache",
			}}))
		})
})
