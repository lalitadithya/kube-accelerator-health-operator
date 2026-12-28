package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentlock "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/lock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// memoryTaint is the taint of memoryRule.
var memoryTaint = corev1.Taint{
	Key:    "nvidia.com/gpu-memory-error",
	Value:  "true",
	Effect: corev1.TaintEffectNoSchedule,
}

// memoryRule cordons and taints the node of a GpuMemoryError entry, with a priority over the GpuXidError rule.
func memoryRule() incidentv1alpha1.PipelineRule {
	section := incidentv1alpha1.QuarantineSection{
		Cordon: &incidentv1alpha1.Cordon{},
		Taint:  memoryTaint.DeepCopy(),
	}

	return withPriority(sectionRule("gpu-memory-critical", checkMatch("GpuMemoryError"), section), 10)
}

// expectHeld checks that the quarantine holds the node: Quarantined True with message, the cordon and the taints.
func expectHeld(ctx context.Context, name, message string, taints ...corev1.Taint) {
	GinkgoHelper()

	incident := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)
	Expect(quarantinedMessage(incident)).To(Equal(message))

	node := getNode(ctx, name)
	Expect(node.Spec.Unschedulable).To(BeTrue())
	Expect(taintsOf(node)).To(ConsistOf(taints))
}

var _ = Describe("The release of a node", func() {
	const (
		waitsForRemediation = "Waiting for remediation"
		holdsFailed         = "Holding the node: the remediation failed"
		quarantinedAgain    = "Quarantined"
		unquarantined       = "Unquarantined"
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release healthy control releases normally
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps the gate when a deleted request was not the last session entry
	It("waits with the generation of its stored plan while the remediation runs, and releases the node after it",
		func(ctx context.Context) {
			name := uniqueName("repaired")
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")),
			))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)
			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			setEntries(ctx, name, resolvedEntry(entry))
			testStage.settle(ctx, name)

			expectHeld(ctx, name, waitsForRemediation, xidTaint)
			waiting := getIncident(ctx, name)
			Expect(meta.FindStatusCondition(waiting.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", held.Generation),
			)
			Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan stays")
			Expect(waiting.Generation).To(BeNumerically(">", held.Generation))

			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			testStage.settle(ctx, name)

			expectReleased(ctx, name)
			released := getIncident(ctx, name)
			Expect(quarantinedMessage(released)).To(Equal(unquarantined))
			Expect(meta.FindStatusCondition(released.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", released.Generation),
			)
		})

	It("does not release the node while another controller holds the lock of the Incident, and holds the node for "+
		"the remediation that the holder records",
		func(ctx context.Context) {
			name := uniqueName("locked")
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")),
			))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)
			before := getIncident(ctx, name)
			Expect(incidentlock.TryLock(ctx, remediationStage, before)).To(BeTrue())

			setEntries(ctx, name, resolvedEntry(entry))
			resolved := getIncident(ctx, name)

			Expect(testStage.pass(ctx, name)).To(Equal(reconcile.Result{RequeueAfter: incidentlock.RequeueDelay}))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(resolved.ResourceVersion), "the pass writes nothing")
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "the pass does not release the node")

			condition := incidentv1alpha1.StageCondition(
				before,
				incidentv1alpha1.ConditionRemediated,
				metav1.ConditionFalse,
				incidentv1alpha1.ReasonInProgress,
				"Recorded by the spec",
			)

			reply, err := stage.Record(ctx, env.Client, before, remediationStage, &incidentv1alpha1.IncidentStatus{}, condition)
			Expect(err).NotTo(HaveOccurred())
			incidentlock.Record(reply)
			incidentlock.Unlock(before)
			testStage.settle(ctx, name)

			expectHeld(ctx, name, waitsForRemediation, xidTaint)
		})

	Context("with a remediation of the node", func() {
		var (
			name      string
			xid       incidentv1alpha1.IncidentEntry
			memory    incidentv1alpha1.IncidentEntry
			testStage *quarantineStage
		)

		BeforeEach(func(ctx context.Context) {
			name = uniqueName("remediated")
			testStage = newStage(
				ctx,
				pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")), memoryRule()),
			)
			createNode(ctx, name)

			xid, memory = checkEntry("GpuXidError", "gpu-0", true), checkEntry("GpuMemoryError", "gpu-1", false)
			createIncident(ctx, name, xid)
			testStage.settle(ctx, name)
			setEntries(ctx, name, xid, memory)
			testStage.settle(ctx, name)
		})

		resolve := func(ctx context.Context, taints ...corev1.Taint) {
			GinkgoHelper()

			setEntries(ctx, name, resolvedEntry(xid), resolvedEntry(memory))
			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)
			testStage.settle(ctx, name)
			expectHeld(ctx, name, waitsForRemediation, taints...)
		}

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release quarantine during the test fails the attempt
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate when the last request is deleted while the node fails readiness
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check keeps an already released node released when a later node fails its check
		It("holds the node again when an entry opens again during its remediation", func(ctx context.Context) {
			resolve(ctx, xidTaint)

			setEntries(ctx, name, xid, resolvedEntry(memory))
			testStage.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)

			testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			testStage.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check lets a later request with the same tests clear the failed entry and release the node
		DescribeTable("puts back the parts of the stored plan that an operator removes from a node that it holds, and "+
			"writes nothing",
			func(ctx context.Context, remediated, message string) {
				resolve(ctx, xidTaint)
				testStage.recordRemediated(ctx, name, remediated)
				testStage.settle(ctx, name)
				expectHeld(ctx, name, message, xidTaint)
				held := getIncident(ctx, name)

				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(xidTaintKey)(node)
				})
				testStage.settle(ctx, name)

				expectNoRecord(ctx, held)
				expectHeld(ctx, name, message, xidTaint)
			},
			Entry("while the remediation runs", incidentv1alpha1.ReasonInProgress, waitsForRemediation),
			Entry("after the remediation failed", incidentv1alpha1.ReasonFailed, holdsFailed),
		)

		// NVSentinel: fault-quarantine/pkg/informer/k8s_client_test.go: TestUnTaintAndUnCordonNode_NoChanges
		It("releases a node that an operator uncordoned after its remediation, with no change of the Node",
			func(ctx context.Context) {
				resolve(ctx, xidTaint)
				testStage.recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(xidTaintKey)(node)
				})
				uncordoned := getNode(ctx, name)

				testStage.settle(ctx, name)

				expectReleased(ctx, name)
				Expect(getNode(ctx, name).ResourceVersion).To(
					Equal(uncordoned.ResourceVersion),
					"the check of the cache changes nothing on the Node",
				)
			})
	})

	It("lifts on each pass a cordon that comes back after the release, until the delete of the Incident",
		func(ctx context.Context) {
			name := uniqueName("forced-release")
			testStage := newStage(ctx, pipelinePolicy(
				uniqueName("gpu"),
				xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError")),
			))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			testStage.settle(ctx, name)
			setEntries(ctx, name, resolvedEntry(entry))
			testStage.recordNoValidation(ctx, name)
			testStage.settle(ctx, name)
			expectReleased(ctx, name)
			released := getIncident(ctx, name)

			for range 2 {
				updateNode(ctx, name, cordoned)
				testStage.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectNoRecord(ctx, released)
			}

			addNodeConditionsFinalizer(ctx, name)
			deleteIncident(ctx, name)
			updateNode(ctx, name, cordoned)
			testStage.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "a deleted Incident lifts nothing")
		})
})

// addNodeConditionsFinalizer adds the finalizer of the node condition controller to the Incident, as it does.
func addNodeConditionsFinalizer(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, incidentv1alpha1.NodeConditionsFinalizer)
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// deleteIncident deletes the Incident, as an operator does, and checks that a finalizer keeps it.
func deleteIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, getIncident(ctx, name))).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil(), "the finalizer keeps the deleted Incident")
}
