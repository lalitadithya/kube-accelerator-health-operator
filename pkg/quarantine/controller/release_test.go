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
)

// memoryTaint is the taint of memoryRule.
var memoryTaint = corev1.Taint{Key: "nvidia.com/gpu-memory-error", Value: "true", Effect: corev1.TaintEffectNoSchedule}

// memoryRule cordons and taints the node of a GpuMemoryError failure, with a priority over the GpuXidError rule.
func memoryRule() v1alpha1.PipelineRule {
	return withPriority(sectionRule("gpu-memory-critical", checkMatch("GpuMemoryError"),
		v1alpha1.QuarantineSection{Cordon: &v1alpha1.Cordon{}, Taint: memoryTaint.DeepCopy()}), 10)
}

// startValidation creates the ValidationRequest of the tests for the node, and records it, as the remediation does.
func (s *quarantineStage) startValidation(ctx context.Context, name string, tests ...string) string {
	GinkgoHelper()

	request := uniqueName(name + "-validation")
	createValidationRequest(ctx, request, []string{name}, tests...)
	s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)

	return request
}

// endValidation sets the phase of the ValidationRequest, and records it, as the lifecycle and remediation stages do.
func (s *quarantineStage) endValidation(ctx context.Context, name, request string, phase v1alpha1.ValidationPhase,
	tests ...string) {
	GinkgoHelper()

	setValidationPhase(ctx, request, phase)

	reason := v1alpha1.ReasonSucceeded
	if phase == v1alpha1.ValidationPhaseFailed {
		reason = v1alpha1.ReasonFailed
	}

	s.recordRemediated(ctx, name, reason)
}

// expectHeld checks that the quarantine holds the node: Quarantined True with message, the cordon and the taints.
func expectHeld(ctx context.Context, name, message string, taints ...corev1.Taint) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
	Expect(quarantinedMessage(incident)).To(Equal(message))

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeTrue())
	Expect(taintsOf(node)).To(ConsistOf(taints))
}

var _ = Describe("The release of a node", func() {
	const (
		waitsForValidation = "Waiting for remediation"
		holdsFailed        = "Holding the node: the remediation failed"
		quarantinedAgain   = "Quarantined"
		validated          = "Unquarantined"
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
			s.recordRemediated(ctx, name, reason)
			s.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectReleased(ctx, name)
			Expect(quarantinedMessage(getIncident(ctx, name))).To(Equal(message))
		},
		Entry("a rule that names no test", v1alpha1.ReasonSucceeded, validated),
	)

	It("waits with the generation of its stored plan while the remediation runs, and releases the node after it",
		func(ctx context.Context) {
			name := uniqueName("repaired")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			s.recordFullDrain(ctx, name)
			s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			setFailures(ctx, name, resolvedFailure(failure))
			s.settle(ctx, name)

			expectHeld(ctx, name, waitsForValidation, xidTaint)
			waiting := getIncident(ctx, name)
			Expect(meta.FindStatusCondition(waiting.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", held.Generation))
			Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan stays")
			Expect(waiting.Generation).To(BeNumerically(">", held.Generation))

			s.recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			s.settle(ctx, name)

			expectReleased(ctx, name)
			released := getIncident(ctx, name)
			Expect(quarantinedMessage(released)).To(Equal(validated))
			Expect(meta.FindStatusCondition(released.Status.Conditions, v1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", released.Generation))
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	It("lifts the quarantine of each failure when the node gets no validation", func(ctx context.Context) {
		name := uniqueName("no-matching-tests")
		s := newStage(ctx,
			pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")), memoryRule()))
		createNode(ctx, name)
		xid, memory := checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", false)
		createIncident(ctx, name, xid)
		s.settle(ctx, name)
		setFailures(ctx, name, xid, memory)
		s.settle(ctx, name)
		Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(xidTaint))

		setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
		s.recordNoValidation(ctx, name)
		s.settle(ctx, name)

		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
		Expect(getIncident(ctx, name).Status.Quarantine.Plan.Taints).To(ConsistOf(
			v1alpha1.QuarantineTaint{Key: xidTaint.Key, Value: xidTaint.Value, Effect: xidTaint.Effect},
			v1alpha1.QuarantineTaint{Key: memoryTaint.Key, Value: memoryTaint.Value, Effect: memoryTaint.Effect}))
	})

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
			xid, memory = checkFailure("GpuXidError", "gpu-0", true), checkFailure("GpuMemoryError", "gpu-1", false)
			createIncident(ctx, name, xid)
			s.settle(ctx, name)
			setFailures(ctx, name, xid, memory)
			s.settle(ctx, name)
		})

		resolve := func(ctx context.Context, taints ...corev1.Taint) string {
			GinkgoHelper()

			s.recordFullDrain(ctx, name)
			setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
			request := s.startValidation(ctx, name, tests...)
			s.settle(ctx, name)
			expectHeld(ctx, name, waitsForValidation, taints...)

			return request
		}

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
		It("holds the node while its validation runs, and releases it when the validation succeeds",
			func(ctx context.Context) {
				setFailures(ctx, name, resolvedFailure(xid), memory)
				s.settle(ctx, name)
				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
				Expect(taintsOf(getNode(ctx, name))).To(ConsistOf(memoryTaint),
					"the move to the degraded failure lifts the taint that only the old plan has")

				request := resolve(ctx, memoryTaint)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				node := getNode(ctx, name)
				Expect(node.Spec.Unschedulable).To(BeFalse())
				Expect(node.Spec.Taints).To(BeEmpty())
				incident := expectQuarantined(ctx, name, metav1.ConditionFalse, v1alpha1.ReasonUnquarantined)
				Expect(quarantinedMessage(incident)).To(Equal(validated))
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release/quarantine during the test fails the attempt
		It("holds the node again when a failure opens again during its validation", func(ctx context.Context) {
			request := resolve(ctx, xidTaint)

			setFailures(ctx, name, xid, resolvedFailure(memory))
			s.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)

			s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
			s.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
		It("holds a node that failed its validation, and applies nothing again when an operator uncordons it",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, holdsFailed, xidTaint)
				failed := getIncident(ctx, name)

				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(xidTaintKey)(node)
				})
				s.settle(ctx, name)

				expectNoRecord(ctx, failed)
				Expect(quarantinedMessage(failed)).To(Equal(holdsFailed))
				node := getNode(ctx, name)
				Expect(node.Spec.Unschedulable).To(BeFalse(), "the wait applies nothing again")
				Expect(taintsOf(node)).To(BeEmpty())
			})

		It("releases a node that an operator uncordoned during its validation, with no change of the Node",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)
				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(xidTaintKey)(node)
				})
				s.settle(ctx, name)
				uncordoned := getNode(ctx, name)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				expectReleased(ctx, name)
				Expect(getNode(ctx, name).ResourceVersion).To(Equal(uncordoned.ResourceVersion),
					"the check of the cache changes nothing on the Node")
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check lets a later request with the same tests clear the failed entry and release the node
		It("releases a node that failed its validation when a later validation succeeds",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)
				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseFailed, tests...)
				s.settle(ctx, name)
				expectHeld(ctx, name, holdsFailed, xidTaint)

				later := s.startValidation(ctx, name, "nccl-test", "dcgm-diag-test")
				s.settle(ctx, name)
				expectHeld(ctx, name, waitsForValidation, xidTaint)

				s.endValidation(ctx, name, later, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
		It("holds the node when someone deletes the ValidationRequest of its validation, until the new request "+
			"succeeds",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
				s.settle(ctx, name)
				expectHeld(ctx, name, waitsForValidation, xidTaint)

				s.endValidation(ctx, name, request, v1alpha1.ValidationPhaseSucceeded, tests...)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectReleased(ctx, name)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps the gate when a deleted request was not the last session entry
		It("holds the node when someone deletes its ValidationRequest while another request of the node runs",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)
				other := uniqueName(name + "-other")
				createValidationRequest(ctx, other, []string{name}, "basic")

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
				s.settle(ctx, name)

				expectHeld(ctx, name, waitsForValidation, xidTaint)
			})

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate when the last request is deleted while the node fails readiness
		It("holds the node after someone deleted its ValidationRequest, until a new request succeeds",
			func(ctx context.Context) {
				request := resolve(ctx, xidTaint)
				setFailures(ctx, name, xid, resolvedFailure(memory))
				s.settle(ctx, name)

				deleteObject(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})
				s.settle(ctx, name)
				expectHeld(ctx, name, quarantinedAgain, xidTaint)

				setFailures(ctx, name, resolvedFailure(xid), resolvedFailure(memory))
				createValidationRequest(ctx, request, []string{name}, tests...)
				s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
				s.settle(ctx, name)
				expectHeld(ctx, name, waitsForValidation, xidTaint)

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
			s.recordRemediated(ctx, name, v1alpha1.ReasonInProgress)
			s.settle(ctx, name)
		}

		setFailures(ctx, nodeB, failure)
		setValidationPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)
		for _, name := range []string{nodeA, nodeB} {
			s.recordRemediated(ctx, name, v1alpha1.ReasonSucceeded)
			s.settle(ctx, name)
		}

		Expect(getNode(ctx, nodeA).Spec.Unschedulable).To(BeFalse())
		expectReleased(ctx, nodeA)
		expectHeld(ctx, nodeB, quarantinedAgain, xidTaint)
	})

	It("lifts on each pass a cordon that comes back after the release, until the delete of the Incident",
		func(ctx context.Context) {
			name := uniqueName("forced-release")
			s := newStage(ctx, pipelinePolicy(uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, failure)
			s.settle(ctx, name)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			s.settle(ctx, name)
			expectReleased(ctx, name)
			released := getIncident(ctx, name)

			for range 2 {
				updateNode(ctx, name, cordoned)
				s.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectNoRecord(ctx, released)
			}

			addNodeConditionsFinalizer(ctx, name)
			deleteIncident(ctx, name)
			updateNode(ctx, name, cordoned)
			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "a deleted Incident lifts nothing")
		})
})

// addNodeConditionsFinalizer adds the finalizer of the node condition controller to the Incident, as it does.
func addNodeConditionsFinalizer(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, v1alpha1.NodeConditionsFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// deleteIncident deletes the Incident, as an operator does, and checks that a finalizer keeps it.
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
