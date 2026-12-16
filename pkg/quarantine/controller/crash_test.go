package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of a pass that stops between its two writes, the update of the Node and the record in the Incident, or
// whose write fails. The API server denies the write with a ValidatingAdmissionPolicy, as fault-quarantine fails it
// with an injected HTTP error: the pass ends there, as a crash ends it, and a new stage is the restart.

var _ = Describe("A pass whose write fails", func() {
	var nicTaint = corev1.Taint{Key: "nvidia.com/nic-fault", Value: "true", Effect: corev1.TaintEffectNoSchedule}

	// quarantineWithXid quarantines a new node for a GpuXidError failure, and returns the stage and the failure.
	quarantineWithXid := func(ctx context.Context, name string, rules ...v1alpha1.QuarantineRule) (*quarantineStage,
		v1alpha1.IncidentEntry) {
		GinkgoHelper()

		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), append(rules, xidRule("xid-rule",
			checkMatch("GpuXidError")))...))
		createNode(ctx, name)
		failure := checkFailure("GpuXidError", "gpu-0", true)
		createIncident(ctx, name, failure)
		s.settle(ctx, name)
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		return s, failure
	}

	expectFailedPass := func(ctx context.Context, s *quarantineStage, name string) {
		GinkgoHelper()

		_, err := s.pass(ctx, name)
		Expect(err).To(MatchError(ContainSubstring("denied by the spec")))
	}

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterStartNodeUpdate_RecordsTheSessionOnce
	It("records once a quarantine whose Node update a stage made before it stopped", func(ctx context.Context) {
		name := uniqueName("crash-start")
		s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
		createNode(ctx, name)
		incident := createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
		s.mustPass(ctx, name)
		Expect(getIncident(ctx, name).Finalizers).To(ContainElement(v1alpha1.QuarantineFinalizer))

		allow := denyUpdates(ctx, incident, "status")
		expectFailedPass(ctx, s, name)
		Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		Expect(getIncident(ctx, name).Status.Quarantine).To(BeNil())

		allow()
		startStage(ctx).settle(ctx, name)

		quarantinedIncident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		Expect(quarantinedIncident.Status.Quarantine.Cordoned).To(BeTrue())
		Expect(quarantinedIncident.Status.Quarantine.Taints).To(HaveLen(1))
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeTrue())
		Expect(taintsOf(node)).To(ConsistOf(xidTaint))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterStartNodeUpdate_RecordsTheSessionOnce
	// BUG: a pass updates the Node before it records the quarantine (quarantine.go:216 and quarantine.go:224). When the
	// stage stops between the two writes, the next pass finds the cordon and the taint of the quarantine on the Node,
	// with no record, and records them as pre-existing (addSessionCordon and reconcileTaintsWithNode): the release
	// leaves the node cordoned and tainted. fault-quarantine writes its quarantine annotations in the Node update
	// itself, so after a restart it knows the cordon and the taints as its own. Needed: a record of the quarantine
	// that a pass applies before, or with, its Node update, so that the pass after a crash tells its own cordon and
	// taints from those of someone else.
	PIt("lifts at the release the cordon and the taint of a quarantine whose Node update a stage made before it stopped",
		func(ctx context.Context) {
			name := uniqueName("crash-start-release")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			failure := checkFailure("GpuXidError", "gpu-0", true)
			incident := createIncident(ctx, name, failure)
			s.mustPass(ctx, name)
			allow := denyUpdates(ctx, incident, "status")
			expectFailedPass(ctx, s, name)
			allow()
			restarted := startStage(ctx)
			restarted.settle(ctx, name)

			setFailures(ctx, name, resolvedFailure(failure))
			restarted.recordNoValidation(ctx, name)
			restarted.settle(ctx, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeFalse())
			Expect(node.Spec.Taints).To(BeEmpty())
			expectReleased(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestNewPlan_NodesAndViews_ChooseTheFirstStep1Rule/an uncordon of a start that a crash left unrecorded records the cancel
	// BUG: the cause of the spec above. When someone uncordons the node after a stage stopped between the Node update
	// of a quarantine and its record, the next pass knows of no quarantine: it cordons the node again, and records the
	// taint of the quarantine as pre-existing. fault-quarantine finds its own entry in the quarantine annotation of the
	// Node, and records the cancel. Needed: the record of the quarantine before, or with, its Node update.
	PIt("cancels a quarantine whose Node update a stage made before it stopped, when someone uncordons the node",
		func(ctx context.Context) {
			name := uniqueName("crash-start-uncordon")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
			createNode(ctx, name)
			incident := createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			s.mustPass(ctx, name)
			allow := denyUpdates(ctx, incident, "status")
			expectFailedPass(ctx, s, name)
			allow()

			updateNode(ctx, name, uncordon)
			startStage(ctx).settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectCancelled(ctx, name, uncordonedMessage)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterReleaseNodeUpdate_RecordsReleased
	It("records the release whose Node update a stage made before it stopped", func(ctx context.Context) {
		name := uniqueName("crash-release")
		s, failure := quarantineWithXid(ctx, name)
		setFailures(ctx, name, resolvedFailure(failure))
		s.recordNoValidation(ctx, name)

		allow := denyUpdates(ctx, getIncident(ctx, name), "status")
		expectFailedPass(ctx, s, name)
		node := getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		allow()
		startStage(ctx).settle(ctx, name)

		node = getNode(ctx, name)
		Expect(node.Spec.Unschedulable).To(BeFalse())
		Expect(node.Spec.Taints).To(BeEmpty())
		expectReleased(ctx, name)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FailedStartNodeUpdate_NeverRecordsOrCordons
	It("neither records nor cordons while the Node updates fail, and quarantines the node once they work",
		func(ctx context.Context) {
			name := uniqueName("failed-start")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"), xidRule("xid-rule", checkMatch("GpuXidError"))))
			node := createNode(ctx, name)
			createIncident(ctx, name, checkFailure("GpuXidError", "gpu-0", true))
			allow := denyUpdates(ctx, node, "")

			s.mustPass(ctx, name) // the finalizer comes first
			expectFailedPass(ctx, s, name)
			expectFailedPass(ctx, s, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			incident := getIncident(ctx, name)
			Expect(incident.Status.Conditions).To(BeEmpty())
			Expect(incident.Status.Quarantine).To(BeNil())

			allow()
			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FailedJoin_NeverReleasesWhileTheFaultIsOpen
	It("does not release the node while a new failure is open and the Node update of its join fails",
		func(ctx context.Context) {
			name := uniqueName("failed-join")
			s, xid := quarantineWithXid(ctx, name,
				v1alpha1.QuarantineRule{Name: "nic-rule", Match: checkMatch("NicFault"), Taint: nicTaint.DeepCopy()})
			setFailures(ctx, name, resolvedFailure(xid), checkFailure("NicFault", "gpu-1", true))

			allow := denyUpdates(ctx, getNode(ctx, name), "")
			expectFailedPass(ctx, s, name)

			node := getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint))
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			allow()
			s.settle(ctx, name)

			node = getNode(ctx, name)
			Expect(node.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(node)).To(ConsistOf(xidTaint, nicTaint))
			expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/recovery_node_test.go: TestFinalRecoveryRetriesAfterAtomicUnquarantineFailure
	It("keeps the quarantine when the Node update of the release fails, and releases the node at a later pass",
		func(ctx context.Context) {
			name := uniqueName("failed-release")
			s, failure := quarantineWithXid(ctx, name)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)

			allow := denyUpdates(ctx, getNode(ctx, name), "")
			expectFailedPass(ctx, s, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
			incident := expectQuarantined(ctx, name, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			Expect(incident.Status.Quarantine).NotTo(BeNil())

			allow()
			s.settle(ctx, name)

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeFalse())
			expectReleased(ctx, name)
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_FaultOpensAgainWhileTheCacheLags_KeepsTheNodeCordoned
	// BUG: the release decides from the Incident that the pass read from the informers (releaseResolved,
	// release.go:100), and the record of the release carries no resourceVersion (RecordQuarantine). When the informers
	// lag behind the router, the stage lifts the quarantine of an Incident whose failure is open again, and a later pass
	// quarantines the node again: new pods can land on the failed node in between. fault-quarantine reads the
	// NodeHealth object from the API server before a release. Needed: read the Incident from the API server before the
	// Node update of the release.
	PIt("keeps the node quarantined when its failure opens again before a release that reads a lagging Incident",
		func(ctx context.Context) {
			name := uniqueName("lagging-incident")
			s, failure := quarantineWithXid(ctx, name)
			setFailures(ctx, name, resolvedFailure(failure))
			s.recordNoValidation(ctx, name)
			syncInformers(ctx)

			// The pass gets the Incident from the informers before they deliver the failure that opens again.
			lagging := getIncident(ctx, name)
			setFailures(ctx, name, failure)
			Expect(s.quarantineIncident(ctx, lagging)).To(Succeed())

			Expect(getNode(ctx, name).Spec.Unschedulable).To(BeTrue())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_RefusedFault_DoesNotHoldBackOtherFaults/fault whose rule label an admission webhook refuses with 403
	// BUG: a pass applies the actions of every failure in one Node update (quarantine.go:216). When the API server or
	// an admission webhook refuses the action of one failure, such as its label, each pass fails, and the actions of
	// the other failures never apply: the node is never quarantined. fault-quarantine then applies the actions of each
	// fault in its own Node update. Needed: after a refusal (400, 403 or 422) of the Node update, apply the actions of
	// each failure in its own update.
	PIt("applies the actions of a failure when the API server refuses the action of another failure",
		func(ctx context.Context) {
			const refusedLabel = "example.com/refused"

			name := uniqueName("refused")
			s := newStage(ctx, quarantinePolicy(uniqueName("gpu"),
				labelRule("refused-rule", checkMatch("RefusedFault"), refusedLabel, "yes"),
				v1alpha1.QuarantineRule{Name: "nic-rule", Match: checkMatch("NicFault"), Cordon: true,
					Taint: nicTaint.DeepCopy()}))
			node := createNode(ctx, name)
			denyUpdatesUnless(ctx, node, "",
				"!has(object.metadata.labels) || !('"+refusedLabel+"' in object.metadata.labels)",
				func(obj client.Object) { obj.SetLabels(map[string]string{refusedLabel: "yes"}) })
			createIncident(ctx, name, checkFailure("RefusedFault", "gpu-0", true), checkFailure("NicFault", "gpu-1", true))

			for range 3 {
				_, _ = s.pass(ctx, name)
			}

			current := getNode(ctx, name)
			Expect(current.Spec.Unschedulable).To(BeTrue())
			Expect(taintsOf(current)).To(ConsistOf(nicTaint))
		})
})
