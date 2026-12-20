package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
)

// memoryTaint is the taint of memoryRule.
var memoryTaint = corev1.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: corev1.TaintEffectNoSchedule}

// memoryRule cordons and taints the node of a fatal GpuMemoryError failure, with a priority over the GpuXidError rule.
func memoryRule() v1alpha1.PipelineRule {
	return withPriority(sectionRule("gpu-memory-critical", fatalCheckMatch("GpuMemoryError"),
		v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: memoryTaint.DeepCopy()}), 10)
}

// startValidation creates the ValidationRequest of the tests for the node, and records it, as the revalidation does.
func (s *quarantineStage) startValidation(ctx context.Context, name string, tests ...string) string {
	GinkgoHelper()

	request := uniqueName(name + "-validation")
	createValidationRequest(ctx, request, []string{name}, tests...)
	s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, tests...)

	return request
}

// endValidation sets the phase of the ValidationRequest, and records it, as the lifecycle and revalidation stages do.
func (s *quarantineStage) endValidation(ctx context.Context, name, request string, phase v1alpha1.ValidationPhase,
	tests ...string) {
	GinkgoHelper()

	setValidationPhase(ctx, request, phase)

	reason := v1alpha1.ReasonSucceeded
	if phase == v1alpha1.ValidationPhaseFailed {
		reason = v1alpha1.ReasonFailed
	}

	s.recordRevalidation(ctx, name, reason, request, tests...)
}

// expectHeld checks that the quarantine holds the node: the condition Quarantined, the cordon and the taints.
func expectHeld(ctx context.Context, name string, status metav1.ConditionStatus, reason, message string,
	taints ...corev1.Taint) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, status, reason)
	Expect(quarantinedMessage(incident)).To(Equal(message))
	Expect(v1alpha1.QuarantineHolds(incident.Status.Conditions)).To(BeTrue())
	Expect(incident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeTrue())
	Expect(taintsOf(node)).To(ConsistOf(taints))
}

var _ = Describe("The release of a node", func() {
	const (
		waitsForValidation = "The failures of the node are resolved: the quarantine waits for the validation of the node"
		skipped            = "The failures of the node were resolved before their repair: the node gets no validation"
		validated          = "The failures of the node are resolved, and the node passed its validation"
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	DescribeTable("lifts the whole quarantine when the node gets no validation",
		func(ctx context.Context, reason, message string) {
			name := uniqueName("no-tests")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordRevalidation(ctx, name, reason, "")
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectReleased(ctx, name)
			Expect(quarantinedMessage(getIncident(ctx, name))).To(Equal(message))
		},
		Entry("a rule that names no test", v1alpha1.ReasonSucceeded, validated),
		Entry("failures that were resolved before their repair", v1alpha1.ReasonSkipped, skipped),
	)

	It("pauses with the generation of a resolution after the remediation, and releases the node after its validation",
		func(ctx context.Context) {
			name := uniqueName("repaired")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			s.recordFullDrain(ctx, name)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, resolvedFailure(failure))
			s.settle(ctx, name)

			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint)
			paused := getIncident(ctx, name)
			Expect(meta.FindStatusCondition(paused.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", paused.Generation))
			Expect(paused.Generation).To(BeNumerically(">", held.Generation))

			request := s.startValidation(ctx, name, "dcgm-diag-test")
			s.settle(ctx, name)
			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint)

			s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, "dcgm-diag-test")
			s.settle(ctx, name)

			expectReleased(ctx, name)
			Expect(quarantinedMessage(getIncident(ctx, name))).To(Equal(validated))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	It("lifts the quarantine of each failure when the node gets no validation", func(ctx context.Context) {
		name := uniqueName("no-matching-tests")
		s := newStage(ctx,
			pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")), memoryRule()))
		createNode(ctx, name)
		xid, memory := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", true)
		createIncident(ctx, name, xid)
		s.settle(ctx, name)
		setFailures(ctx, name, xid, memory)
		s.settle(ctx, name)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint, memoryTaint))

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	DescribeTable("removes a label of an earlier policy, which the cache of the stage does not keep, with no Node "+
		"patch before the release",
		func(ctx context.Context, changed bool) {
			name := uniqueName("stale-label")
			key := "example.com/" + uniqueName("earlier")
			policy := pipelinePolicy(uniqueName("gpu"), labelRule("earlier", checkMatch("GpuXidError"), key, "active"))
			earlier := newStage(ctx, policy)
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			earlier.settle(ctx, name)
			Expect(getNode(ctx, name).Labels).To(HaveKeyWithValue(key, "active"))

			if changed {
				updateNode(ctx, name, func(node *corev1.Node) { node.Labels[key] = "changed" })
				updateNode(ctx, name, func(node *corev1.Node) { node.Labels[key] = "active" })
			}

			setRules(ctx, policy, cordonRule("cordon", checkMatch("GpuXidError")))
			requests := &nodeRequests{}
			s := startStageWithNodes(ctx, nil, nil, countingNodes(name, requests))
			s.settle(ctx, name)
			Expect(requests.patches.Load()).To(BeEquivalentTo(1), "the cordon of the rule, and no patch with no change")
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

			cached := &corev1.Node{}
			Expect(s.informers.Get(ctx, client.ObjectKey{Name: name}, cached)).To(Succeed())
			Expect(cached.Labels).NotTo(HaveKey(key))

			requests.patches.Store(0)
			requests.reads.Store(0)

			const passes = 3
			for range passes {
				s.mustPass(ctx, name)
			}

			Expect(requests.patches.Load()).To(BeZero(), "a pass with no change sends no Node patch")
			Expect(requests.reads.Load()).To(BeEquivalentTo(passes), "a pass reads the Node once for the label")
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Labels).NotTo(HaveKey(key))
			Expect(node.Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		},
		Entry("a label that the field manager of the stage owns", false),
		Entry("a label that another field manager changed", true),
	)

	Context("with a validation of the node", func() {
		var (
			name   string
			xid    v1alpha1.IncidentEntry
			memory v1alpha1.IncidentEntry
			s      *quarantineStage
		)

		tests := []string{"dcgm-diag-test", "nccl-test"}

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("validated")
			s = newStage(ctx,
				pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")),
					memoryRule()))
			createNode(ctx, name)
			xid, memory = checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", true)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)
			setFailures(ctx, name, xid, memory)
			s.settle(ctx, name)
		})

		resolve := func(ctx context.Context) string {
			GinkgoHelper()

			s.recordFullDrain(ctx, name)
			setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
			request := s.startValidation(ctx, name, tests...)
			s.settle(ctx, name)
			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
				memoryTaint)

			return request
		}

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
		It("holds the node while its validation runs, and releases it when the validation succeeds",
			func(ctx context.Context) {
				setFailures(ctx, name, resolvedFailure(xid), memory)
				s.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())

				request := resolve(ctx)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				node := getNode(ctx, name)
				Expect(node.Spec.Unschedulable).To(BeFalse())
				Expect(node.Spec.Taints).To(BeEmpty())
				incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
				Expect(quarantinedMessage(incident)).To(Equal(validated))
			})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationFailureKeepsNodeQuarantined
		It("holds the node until the revalidation stage decides its validation", func(ctx context.Context) {
			setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
			s.settle(ctx, name)

			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint, memoryTaint)
		})

		It("holds the node until the condition Revalidated has the generation of the resolved Incident",
			func(ctx context.Context) {
				s.recordFullDrain(ctx, name)
				s.recordRevalidation(ctx, name, v1alpha1.ReasonSucceeded, "")
				setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
				s.settle(ctx, name)

				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
					memoryTaint)

				s.recordRevalidation(ctx, name, v1alpha1.ReasonSucceeded, "")
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release/quarantine during the test fails the attempt
		It("holds the node again when a failure opens again during its validation", func(ctx context.Context) {
			request := resolve(ctx)

			setFailures(ctx, name, xid, resolvedFailure(memory))
			s.settle(ctx, name)
			expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"A failure of the node is open again: the quarantine holds", xidTaint, memoryTaint)

			s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
			s.settle(ctx, name)
			expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"A failure of the node is open again: the quarantine holds", xidTaint, memoryTaint)
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check fails a request that completes from Pending when the node is not ready at release
		PIt("holds a node that failed its validation until someone deletes the failed ValidationRequest",
			func(ctx context.Context) {
				request := resolve(ctx)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"The node failed the ValidationRequest "+request+": the quarantine holds until someone deletes "+
						"the request, or a later ValidationRequest with the same tests succeeds", xidTaint, memoryTaint)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
		It("holds a node that failed its validation, and cordons it again when an operator uncordons it",
			func(ctx context.Context) {
				request := resolve(ctx)
				held := "The node did not pass its validation (Revalidated is Failed): the quarantine holds until " +
					"someone deletes the Incident"

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, held, xidTaint, memoryTaint)
				failed := getIncident(ctx, name)

				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(memoryTaint.Key)(node)
				})
				s.settle(ctx, name)

				expectNoRecord(ctx, failed)
				expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, held, xidTaint, memoryTaint)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check lets a later request with the same tests clear the failed entry and release the node
		PIt("releases a node that failed its validation when a later ValidationRequest with the same tests succeeds",
			func(ctx context.Context) {
				request := resolve(ctx)
				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)

				later := uniqueName(name + "-again")
				createValidationRequest(ctx, later, []string{name}, "nccl-test", "dcgm-diag-test")
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
					memoryTaint)

				setValidationPhase(ctx, later, v1alpha1.ValidationPhaseSucceeded)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
		It("holds the node when someone deletes the ValidationRequest of its validation, until the new request succeeds",
			func(ctx context.Context) {
				request := resolve(ctx)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
					memoryTaint)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps the gate when a deleted request was not the last session entry
		It("holds the node when someone deletes its ValidationRequest while another request of the node runs",
			func(ctx context.Context) {
				request := resolve(ctx)
				other := uniqueName(name + "-other")
				createValidationRequest(ctx, other, []string{name}, "basic")

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, tests...)
				s.settle(ctx, name)

				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
					memoryTaint)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate when the last request is deleted while the node fails readiness
		It("holds the node after someone deleted its ValidationRequest, until a new request succeeds",
			func(ctx context.Context) {
				request := resolve(ctx)
				setFailures(ctx, name, xid, resolvedFailure(memory))
				s.settle(ctx, name)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"A failure of the node is open again: the quarantine holds", xidTaint, memoryTaint)

				setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint,
					memoryTaint)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps an already released node released when a later node fails its check
	It("releases each node of a shared ValidationRequest by its own Incident", func(ctx context.Context) {
		nodeA, nodeB := uniqueName("shared-a"), uniqueName("shared-b")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
		failure := checkFailure("GpuXidError", "gpu-0", true)
		for _, name := range []string{nodeA, nodeB} {
			createNode(ctx, name)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			s.recordFullDrain(ctx, name)
			setFailures(ctx, name, resolvedFailure(failure))
		}

		request := uniqueName("shared-validation")
		createValidationRequest(ctx, request, []string{nodeA, nodeB}, "dcgm-diag-test")
		for _, name := range []string{nodeA, nodeB} {
			s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, "dcgm-diag-test")
			s.settle(ctx, name)
		}

		setFailures(ctx, nodeB, failure)
		setValidationPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)
		for _, name := range []string{nodeA, nodeB} {
			s.recordRevalidation(ctx, name, v1alpha1.ReasonSucceeded, request, "dcgm-diag-test")
			s.settle(ctx, name)
		}

		Expect(getNode(ctx, nodeA).Spec.Unschedulable).To(BeFalse())
		expectReleased(ctx, nodeA)
		expectHeld(ctx, nodeB, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"A failure of the node is open again: the quarantine holds", xidTaint)
	})
})

// deleteIncident deletes the Incident, as an operator does. The finalizer of the stage keeps it.
func deleteIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, getIncident(ctx, name))).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil(), "the finalizer keeps the deleted Incident")
}

// expectGone checks that the Incident is gone.
func expectGone(ctx context.Context, name string) {
	GinkgoHelper()

	err := env.Client.Get(ctx, client.ObjectKey{Name: name}, &v1alpha1.Incident{})
	Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident %s is not gone: %v", name, err)
}

// The deletion of an Incident lifts its quarantine, whatever the failures and the validation say.
var _ = Describe("The deletion of an Incident", func() {
	const failedTest = "dcgm-diag-test"

	failure := checkFailure("GpuXidError", "gpu-0", true)

	DescribeTable("lifts the quarantine from the Node, records the release, and then removes the finalizer",
		func(ctx context.Context, preExisting bool, prepare func(ctx context.Context, s *quarantineStage, name string)) {
			name := uniqueName("deleted")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))

			var options []func(*corev1.Node)
			if preExisting {
				options = append(options, cordoned, withTaints(xidTaint))
			}

			createNode(ctx, name, options...)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			expectFullQuarantine(ctx, name)
			prepare(ctx, s, name)
			Expect(v1alpha1.QuarantineHolds(getIncident(ctx, name).Status.Conditions)).To(BeTrue())

			deleteIncident(ctx, name)
			s.mustPass(ctx, name)

			incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
			Expect(quarantinedMessage(incident)).To(Equal("The Incident is deleted: the stage lifted the quarantine"))
			Expect(incident.Status.Quarantine).To(BeNil())
			Expect(incident.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer),
				"the finalizer stays for one more pass, so the other stages see the release")

			node := getNode(ctx, name)
			Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
			Expect(node.Spec.Unschedulable).To(Equal(preExisting))

			if preExisting {
				Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			} else {
				Expect(node.Spec.Taints).To(BeEmpty())
			}

			s.mustPass(ctx, name)
			expectGone(ctx, name)
		},
		Entry("a quarantine that holds while a failure is open", false,
			func(context.Context, *quarantineStage, string) {}),
		Entry("a release that waits for the validation of the node", false,
			func(ctx context.Context, s *quarantineStage, name string) {
				setFailures(ctx, name, resolvedFailure(failure))
				s.startValidation(ctx, name, failedTest)
				s.settle(ctx, name)
				expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused)
			}),
		Entry("the hold of a node that failed its validation", false,
			func(ctx context.Context, s *quarantineStage, name string) {
				setFailures(ctx, name, resolvedFailure(failure))
				request := s.startValidation(ctx, name, failedTest)
				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, failedTest)
				s.settle(ctx, name)
				held := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
				Expect(quarantinedMessage(held)).To(HaveSuffix("the quarantine holds until someone deletes the Incident"))
			}),
		Entry("a quarantine that keeps the cordon and the taint that the node had before it", true,
			func(context.Context, *quarantineStage, string) {}),
	)

	It("applies no part of the quarantine again after the deletion", func(ctx context.Context) {
		name := uniqueName("deleted-uncordoned")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
		createNode(ctx, name)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)

		nodeUpdates := countUpdates(ctx, getNode(ctx, name))
		updateNode(ctx, name, uncordon)
		deleteIncident(ctx, name)
		s.settle(ctx, name)

		Expect(nodeUpdates()).To(Equal(2), "the uncordon, and the release with no repair before it")
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		Expect(node.Labels).NotTo(HaveKey(faultLabelKey))
		expectGone(ctx, name)
	})

	It("removes the finalizer at once when no quarantine holds the node", func(ctx context.Context) {
		name := uniqueName("deleted-unrecorded")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
		createNode(ctx, name)
		createIncident(ctx, name, failure)
		s.mustPass(ctx, name)
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))
		before := getNode(ctx, name)

		deleteIncident(ctx, name)
		s.mustPass(ctx, name)

		expectGone(ctx, name)
		Expect(getNode(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
	})

	It("decides the release in step 2, lifts it in step 4, records it in step 5, and removes the finalizer in the next "+
		"pass", func(ctx context.Context) {
		name := uniqueName("deleted-steps")
		s := newStage(ctx, pipelinePolicy(uniqueName("gpu"), fullRule()))
		createNode(ctx, name)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		expectFullQuarantine(ctx, name)

		deleteIncident(ctx, name)
		s.syncInformers(ctx)
		incident, node := healthcache.QuarantineIncident(getIncident(ctx, name)), getNode(ctx, name)

		proceed, finalizer, err := s.checkPreconditions(ctx, incident)
		Expect(err).NotTo(HaveOccurred())
		Expect(proceed).To(BeTrue(), "a deleted Incident whose quarantine holds on its Node goes on to step 2")
		Expect(finalizer).To(BeTrue(), "the finalizer stays until the release is recorded")
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(incident.ResourceVersion), "step 1 writes nothing")

		decision, err := s.decide(ctx, incident)
		Expect(err).NotTo(HaveOccurred())
		Expect(decision.quarantine).To(BeNil(), "the decision of a release has no quarantine")
		Expect(getNode(ctx, name).ResourceVersion).To(Equal(node.ResourceVersion))
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(incident.ResourceVersion))

		condition, requeueAfter, err := s.execute(ctx, decision)
		Expect(err).NotTo(HaveOccurred())
		Expect(requeueAfter).To(BeZero())
		Expect(condition).To(And(HaveField("Status", metav1.ConditionFalse),
			HaveField("Reason", v1alpha1.ReasonUnquarantined), HaveField("Message", incidentDeleted)))
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())

		Expect(recordChanged(incident, decision.quarantine, condition)).To(BeTrue())
		Expect(s.persistCondition(ctx, incident, decision.quarantine, condition)).To(Succeed())
		recorded := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		Expect(recorded.Status.Quarantine).To(BeNil())
		Expect(recorded.Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer),
			"the record of the release comes before the removal")

		s.mustPass(ctx, name)
		expectGone(ctx, name)
	})
})
