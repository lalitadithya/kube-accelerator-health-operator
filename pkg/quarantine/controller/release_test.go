package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the tests that a quarantine keeps, and of the release of a node that its quarantine handed off to a
// validation. The remediation stage creates the ValidationRequest of a node whose failures are resolved after a full
// drain, and records the condition Revalidated: the specs do its part, with the store, and the part of the lifecycle
// stage, which sets the phase of the requests. The ValidationRequests of a node are its validation session, as the
// validation session annotation of the lifecycle-manager of NVSentinel is.

var memoryTaint = corev1.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: corev1.TaintEffectNoSchedule}

// startValidation creates the ValidationRequest of the tests of the node of the Incident, and records it, as the
// remediation stage does after the failures of the node are resolved.
func (s *quarantineStage) startValidation(ctx context.Context, name string, tests ...string) string {
	GinkgoHelper()

	request := uniqueName(name + "-validation")
	createValidationRequest(ctx, request, []string{name}, tests...)
	s.recordRevalidation(ctx, name, v1alpha1.ReasonInProgress, request, tests...)

	return request
}

// endValidation sets the phase of the ValidationRequest, and records it, as the lifecycle and the remediation stages
// do.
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
		noValidation       = "The failures of the node are resolved, and the node gets no validation"
		validated          = "The failures of the node are resolved, and no ValidationRequest of the node is unfinished " +
			"or failed"
	)

	waitsFor := func(request string) string {
		return "The failures of the node are resolved: the quarantine waits for the ValidationRequest " + request
	}

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenValidationDisabled
	It("keeps no test when no RemediationPolicy names a test, and lifts the whole quarantine", func(ctx context.Context) {
		name := uniqueName("no-tests")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)

		Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(BeEmpty())

		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
		Expect(quarantinedMessage(incident)).To(Equal(noValidation))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	It("keeps no test when no rule with tests matches a failure of the quarantine", func(ctx context.Context) {
		name := uniqueName("no-matching-tests")
		memoryRule := v1alpha1.QuarantineRule{Name: "gpu-memory-critical", Match: fatalCheckMatch("GpuMemoryError"),
			Cordon: true, Taint: memoryTaint.DeepCopy()}
		s := newStage(ctx,
			quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")), memoryRule),
			remediationPolicy(uniqueName("gpu"), testsRule("nvlink", checkMatch("GpuNvLinkWatch"), "dcgm-diag-test")))
		createNode(ctx, name)
		xid, memory := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", true)
		createIncident(ctx, name, xid, memory)
		s.settle(ctx, name)

		Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(BeEmpty())

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	Context("with the tests of the RemediationPolicies", func() {
		var (
			name   string
			xid    v1alpha1.IncidentEntry
			memory v1alpha1.IncidentEntry
			s      *quarantineStage
		)

		tests := []string{"dcgm-diag-test", "nccl-test"}

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("validated")
			memoryRule := v1alpha1.QuarantineRule{Name: "gpu-memory-critical", Match: fatalCheckMatch("GpuMemoryError"),
				Cordon: true, Taint: memoryTaint.DeepCopy()}
			s = newStage(ctx,
				quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")),
					memoryRule),
				remediationPolicy(uniqueName("gpu"),
					testsRule("dcgm-diag", checkMatch("GpuXidError"), "dcgm-diag-test"),
					testsRule("dcgm-and-nccl", checkMatch("GpuXidError"), "dcgm-diag-test", "nccl-test"),
					testsRule("dcgm-diag-memory", checkMatch("GpuMemoryError"), "dcgm-diag-test")))
			createNode(ctx, name)
			xid, memory = checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", true)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)
			setFailures(ctx, name, xid, memory)
			s.settle(ctx, name)
		})

		// resolve resolves the failures after a full drain, and starts the validation of the node.
		resolve := func(ctx context.Context) string {
			GinkgoHelper()

			s.recordFullDrain(ctx, name)
			setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
			request := s.startValidation(ctx, name, tests...)
			s.settle(ctx, name)
			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsFor(request), xidTaint, memoryTaint)

			return request
		}

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
		It("keeps the tests of each rule that matches a failure, each once, and holds the node while they run",
			func(ctx context.Context) {
				Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(Equal(tests))

				// A test stays after its failure is resolved.
				setFailures(ctx, name, resolvedFailure(xid), memory)
				s.settle(ctx, name)
				Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(Equal(tests))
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
		It("holds the node until the remediation stage decides its validation", func(ctx context.Context) {
			// The remediation stage could not create the ValidationRequest: it recorded no revalidation yet.
			setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
			s.settle(ctx, name)

			expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsForValidation, xidTaint, memoryTaint)
			Expect(getIncident(ctx, name).Status.Quarantine.Tests).To(Equal(tests))
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release/quarantine during the test fails the attempt
		It("holds the node again when a failure opens again during its validation", func(ctx context.Context) {
			// The readiness criterion not-under-quarantine of the lifecycle-manager fails the attempt. Here the
			// quarantine of a resolved Incident holds again when a failure opens again, and the validation does not
			// release the node.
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
		It("holds a node that failed its validation until someone deletes the failed ValidationRequest",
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

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check lets a later request with the same tests clear the failed entry and release the node
		It("releases a node that failed its validation when a later ValidationRequest with the same tests succeeds",
			func(ctx context.Context) {
				request := resolve(ctx)
				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)

				later := uniqueName(name + "-again")
				createValidationRequest(ctx, later, []string{name}, "nccl-test", "dcgm-diag-test")
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsFor(later), xidTaint, memoryTaint)

				setValidationPhase(ctx, later, v1alpha1.ValidationPhaseSucceeded)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
		It("releases the node when someone deletes the ValidationRequest of its validation", func(ctx context.Context) {
			request := resolve(ctx)

			deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
			// The remediation stage records that the node gets no validation (advanceRevalidation).
			s.recordRevalidation(ctx, name, v1alpha1.ReasonStopped, request, tests...)
			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps the gate when a deleted request was not the last session entry
		It("holds the node for another unfinished ValidationRequest of the node when someone deletes its own",
			func(ctx context.Context) {
				request := resolve(ctx)
				other := uniqueName(name + "-other")
				createValidationRequest(ctx, other, []string{name}, "basic")

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				s.recordRevalidation(ctx, name, v1alpha1.ReasonStopped, request, tests...)
				s.settle(ctx, name)

				expectHeld(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonPaused, waitsFor(other), xidTaint, memoryTaint)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate when the last request is deleted while the node fails readiness
		It("holds the node while a failure is open after someone deleted its ValidationRequest, and releases it after",
			func(ctx context.Context) {
				// The lifecycle-manager retains the gate until a later request succeeds. Here the deletion of the
				// request of the Incident skips its tests (decideRelease): the node is released once its failures are
				// resolved again.
				request := resolve(ctx)
				setFailures(ctx, name, xid, resolvedFailure(memory))
				s.settle(ctx, name)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				s.recordRevalidation(ctx, name, v1alpha1.ReasonStopped, request, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"A failure of the node is open again: the quarantine holds", xidTaint, memoryTaint)

				setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})
	})

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps an already released node released when a later node fails its check
	It("releases each node of a shared ValidationRequest by its own Incident", func(ctx context.Context) {
		nodeA, nodeB := uniqueName("shared-a"), uniqueName("shared-b")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))),
			remediationPolicy(uniqueName("gpu"), testsRule("dcgm-diag", checkMatch("GpuXidError"), "dcgm-diag-test")))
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

		// A failure of node B opens again before the request ends.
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
