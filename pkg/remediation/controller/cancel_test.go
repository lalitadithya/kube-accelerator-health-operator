package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The end of the quarantine of a remediated node", func() {
	DescribeTable("cancels a Pending remediation, which gets no request",
		func(ctx SpecContext, reason, why string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)

			if reason == reasonNodeDeleted {
				Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
			}

			endQuarantine(ctx, name, reason)
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonCancelled, "The remediation is cancelled before its RemediationRequest: "+why))
			Expect(incident.Status.Remediation).To(HaveField("Action", reboot), "the section stays")

			pass(ctx, r, name)

			Expect(remediationRequest(ctx, stage.RequestName(name))).To(BeNil())
		},
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/action-node-deleted
		// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
		PEntry("the Node is deleted", reasonNodeDeleted, "the Node of the quarantine was deleted"),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/action
	// fault-remediation cancels the remediation. Here the quarantine stage cordons the node again, and the condition
	// Quarantined stays True, so the remediation goes on.
	It("creates the request of a Pending remediation when someone uncordons the node", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)
		decideOnce(ctx, r, name)

		uncordon(ctx, name)
		pass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
	})

	// As in fault-remediation, the stage does not delete the request, so a plugin that acts on it can finish.
	DescribeTable("cancels a remediation in progress, and keeps its request",
		func(ctx SpecContext, reason, why string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)

			endQuarantine(ctx, name, reason)
			pass(ctx, r, name)

			cancelled := remediatedOf(ctx, name)
			Expect(cancelled).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
				"The remediation is cancelled: "+why+". The stage no longer follows the RemediationRequest "+
					request.Name))
			Expect(cancelled.Message).NotTo(ContainSubstring("deleted it"))
			Expect(remediationRequest(ctx, request.Name).UID).To(Equal(request.UID))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediating
		Entry("the quarantine stage releases the node", v1alpha1.ReasonUnquarantined,
			"the quarantine of the node ended"),
	)

	// The end of the quarantine does not change the generation of the Incident. The cancel clears the generation of the
	// decision, so decidedNotStarted does not count the cancelled remediation as a decision that did not start.
	It("writes nothing in the pass after it cancels a remediation in progress", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)
		request := startedRemediation(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
		pass(ctx, r, name)
		cancelled := getIncident(ctx, name)

		pass(ctx, r, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(cancelled.ResourceVersion))
		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
			"The stage no longer follows the RemediationRequest "+request.Name))
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconciler_CancelledEventCleansAnnotation
	// fault-remediation cancels the remediation. Here the quarantine stage cordons the node again, so the stage follows
	// the request until it ends.
	It("follows the request of a remediation in progress when someone uncordons the node", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)
		request := startedRemediation(ctx, r, name)
		running := getIncident(ctx, name)

		uncordon(ctx, name)
		pass(ctx, r, name)
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion))

		remediationSucceeded(ctx, request.Name)
		pass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/drain succeeded belongs to node drainer
	It("leaves the conditions and the sections of the other stages as they wrote them", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)
		startedRemediation(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
		before := getIncident(ctx, name)

		pass(ctx, r, name)

		after := getIncident(ctx, name)
		Expect(conditionOf(after, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
			v1alpha1.ReasonCancelled))
		Expect(conditionOf(after, v1alpha1.ConditionDrained)).To(Equal(conditionOf(before, v1alpha1.ConditionDrained)))
		Expect(after.Status.Drain).To(Equal(before.Status.Drain))
		Expect(conditionOf(after, v1alpha1.ConditionQuarantined)).
			To(Equal(conditionOf(before, v1alpha1.ConditionQuarantined)))
		Expect(after.Status.Quarantine).To(Equal(before.Status.Quarantine))
	})

	// A remediation that ended keeps its condition and its section. fault-remediation clears its state label instead.
	DescribeTable("writes nothing when no remediation is in progress",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string), reason string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			prepare(ctx, r, name)
			kept := requestsOf(ctx, name)

			if reason == reasonNodeDeleted {
				Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
			}

			endQuarantine(ctx, name, reason)
			ended := getIncident(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(ended.ResourceVersion))
			Expect(requestsOf(ctx, name)).To(Equal(kept))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation succeeded
		Entry("a remediation that succeeded", func(ctx context.Context, r *Reconciler, name string) {
			request := startedRemediation(ctx, r, name)
			remediationSucceeded(ctx, request.Name)
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation failed
		Entry("a remediation that failed", func(ctx context.Context, r *Reconciler, name string) {
			request := startedRemediation(ctx, r, name)
			reportRemediation(ctx, request.Name,
				requestCondition(v1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Failed", "The BMC did not answer"))
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed))
		}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation stopped
		Entry("a remediation that a rule stopped", stoppedByRule, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/state label absent
		Entry("no remediation", func(context.Context, *Reconciler, string) {}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/stopped-node-deleted
		// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
		PEntry("a remediation that a rule stopped, on a Node that is deleted", stoppedByRule, reasonNodeDeleted),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestDeletedNodeCancellationEventMarkedTerminal
	// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
	// In NVSentinel, the garbage collector deletes the maintenance CR of the deleted Node.
	PIt("deletes the request of a remediation in progress when the Node of the quarantine was deleted",
		func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
			endQuarantine(ctx, name, reasonNodeDeleted)

			pass(ctx, r, name)

			Expect(remediationRequest(ctx, request.Name)).To(BeNil())
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
				"The remediation is cancelled: the Node of the quarantine was deleted. The stage no longer follows "+
					"the RemediationRequest "+request.Name+", and deleted it"))
			cancelled := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(cancelled.ResourceVersion))
		})
})

// stoppedByRule runs two passes with a rule that stops the remediation of every failure, and checks the stop. The
// first pass records the decision, and the second pass records the condition Stopped.
func stoppedByRule(ctx context.Context, _ *Reconciler, name string) {
	policies, _ := loadPolicies(ctx, stopRule("hold", matchAll()))
	r := newReconciler(policies)
	pass(ctx, r, name)
	pass(ctx, r, name)
	Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped, "Stopped by"))
}
