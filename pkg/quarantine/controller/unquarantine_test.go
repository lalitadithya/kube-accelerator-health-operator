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
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// memoryTaint is the taint of memoryRule.
var memoryTaint = corev1.Taint{
	Key:    "nvidia.com/gpu-memory-error",
	Value:  "true",
	Effect: corev1.TaintEffectNoSchedule,
}

// memoryRule cordons and taints the node of a GpuMemoryError entry, with a priority over the GpuXidError rule.
func memoryRule() incidentv1alpha1.PipelineRule {
	policy := incidentv1alpha1.QuarantinePolicy{
		Cordon: &incidentv1alpha1.Cordon{Enabled: true},
		Taint:  memoryTaint.DeepCopy(),
	}

	return withPriority(policyRule("gpu-memory-critical", checkMatch("GpuMemoryError"), policy), 10)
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

var _ = Describe("The unquarantine of a node", func() {
	const (
		waitsForRemediation = "Waiting for remediation"
		holdsFailed         = "Holding the node: the remediation failed"
		quarantinedAgain    = "Quarantined"
		unquarantined       = "Unquarantined"
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release healthy control releases normally
	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	It("waits in a manager with the generation of its stored plan while the remediation runs, also while it only "+
		"started, and unquarantines the node after it: a new generation and a change of Remediated each start a reconcile",
		func(ctx context.Context) {
			name := uniqueName("repaired")
			createPolicies(ctx, pipelinePolicy(uniqueName("gpu"), xidRule("gpu-xid-critical", fatalCheckMatch("GpuXidError"))))
			createNode(ctx, name)

			entry := checkEntry("GpuXidError", "gpu-0", true)
			createIncident(ctx, name, entry)
			runController(1)
			eventuallyQuarantined(ctx, name)
			recordRemediated(ctx, name, incidentv1alpha1.ReasonStarted)
			held := expectQuarantined(ctx, name, metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

			setEntries(ctx, name, resolvedEntry(entry))

			Eventually(func() string { return quarantinedMessage(getIncident(ctx, name)) }).
				Should(Equal(waitsForRemediation), "the new generation starts a reconcile")
			expectHeld(ctx, name, waitsForRemediation, xidTaint)
			waiting := getIncident(ctx, name)
			Expect(meta.FindStatusCondition(waiting.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", held.Generation),
			)
			Expect(waiting.Status.Quarantine).To(Equal(held.Status.Quarantine), "the stored plan stays")
			Expect(waiting.Generation).To(BeNumerically(">", held.Generation))

			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)

			Eventually(func() string { return quarantinedMessage(getIncident(ctx, name)) }).
				Should(Equal(unquarantined), "the change of Remediated starts a reconcile")
			expectUnquarantined(ctx, name)
			unquarantined := getIncident(ctx, name)
			Expect(meta.FindStatusCondition(unquarantined.Status.Conditions, incidentv1alpha1.ConditionQuarantined)).To(
				HaveField("ObservedGeneration", unquarantined.Generation),
			)
		})

	It("does not unquarantine the node while another controller holds the lock of the Incident, and holds the node for "+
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
			locked, _, err := incidentlock.TryLock(ctx, sharedtypes.RemediationController, before)
			Expect(err).NotTo(HaveOccurred())
			Expect(locked).To(BeTrue())

			setEntries(ctx, name, resolvedEntry(entry))
			resolved := getIncident(ctx, name)

			Expect(testStage.reconcileOnce(ctx, name)).
				To(Equal(reconcile.Result{}), "no requeue: the unlock queues the Incident")
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(resolved.ResourceVersion), "the reconcile writes nothing")
			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "the reconcile does not unquarantine the node")

			condition := incidentv1alpha1.StageCondition(
				before,
				incidentv1alpha1.ConditionRemediated,
				incidentv1alpha1.ReasonInProgress,
				"Recorded by the spec",
			)

			reply, err := stage.Record(
				ctx,
				env.Client,
				before,
				sharedtypes.RemediationController,
				&incidentv1alpha1.IncidentStatus{},
				condition,
			)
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
			recordRemediated(ctx, name, incidentv1alpha1.ReasonInProgress)
			testStage.settle(ctx, name)
			expectHeld(ctx, name, waitsForRemediation, taints...)
		}

		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check retains the gate and fails the request when a quarantine starts before release quarantine during the test fails the attempt
		It("holds the node again when an entry is unresolved again during its remediation", func(ctx context.Context) {
			resolve(ctx, xidTaint)

			setEntries(ctx, name, xid, resolvedEntry(memory))
			testStage.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)

			recordRemediated(ctx, name, incidentv1alpha1.ReasonSucceeded)
			testStage.settle(ctx, name)
			expectHeld(ctx, name, quarantinedAgain, xidTaint)
		})

		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ManualUncordonWithCancellation
		It("puts back the parts of the stored plan that an operator removes from a node that it holds after a failed "+
			"remediation, and writes nothing",
			func(ctx context.Context) {
				resolve(ctx, xidTaint)
				recordRemediated(ctx, name, incidentv1alpha1.ReasonFailed)
				testStage.settle(ctx, name)
				expectHeld(ctx, name, holdsFailed, xidTaint)
				held := getIncident(ctx, name)

				updateNode(ctx, name, func(node *corev1.Node) {
					uncordon(node)
					removeTaint(xidTaintKey)(node)
				})
				testStage.settle(ctx, name)

				expectNoRecord(ctx, held)
				expectHeld(ctx, name, holdsFailed, xidTaint)
			})
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PassWithNoWork_NeverWritesOrReadsTheNode/unquarantined node
	It("lifts on each reconcile a cordon that comes back after the unquarantine, until the delete of the Incident",
		func(ctx context.Context) {
			name := uniqueName("forced-unquarantine")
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
			expectUnquarantined(ctx, name)
			unquarantined := getIncident(ctx, name)

			for range 2 {
				updateNode(ctx, name, cordoned)
				testStage.settle(ctx, name)

				Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
				expectNoRecord(ctx, unquarantined)
			}

			addHoldFinalizer(ctx, name)
			deleteIncident(ctx, name)
			updateNode(ctx, name, cordoned)
			testStage.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue(), "a deleted Incident lifts nothing")
		})
})

// addHoldFinalizer adds the finalizer of another owner to the Incident, which keeps a deleted Incident.
func addHoldFinalizer(ctx context.Context, name string) {
	GinkgoHelper()

	incident := getIncident(ctx, name)
	incident.Finalizers = append(incident.Finalizers, "example.com/hold")
	Expect(env.Client.Update(ctx, incident)).To(Succeed())
}

// deleteIncident deletes the Incident, as an operator does, and checks that a finalizer keeps it.
func deleteIncident(ctx context.Context, name string) {
	GinkgoHelper()

	Expect(env.Client.Delete(ctx, getIncident(ctx, name))).To(Succeed())
	Expect(getIncident(ctx, name).DeletionTimestamp).NotTo(BeNil(), "the finalizer keeps the deleted Incident")
}
