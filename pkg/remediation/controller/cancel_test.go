package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/requests"
)

// deleteNode deletes the Node named name, as someone who removes the node from the cluster.
func deleteNode(ctx context.Context, name string) {
	Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
}

var _ = Describe("The end of the quarantine of a remediated node", func() {
	DescribeTable("cancels a Pending remediation, which gets no request",
		func(ctx SpecContext, reason, why string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			decideOnce(ctx, r, name)

			if reason == v1alpha1.ReasonNodeDeleted {
				deleteNode(ctx, name)
			}

			endQuarantine(ctx, name, reason)
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonCancelled, "The remediation is cancelled before its RemediationRequest: "+why))
			Expect(incident.Status.Remediation).To(HaveField("Action", reboot), "the section stays")

			pass(ctx, r, name)

			Expect(remediationRequest(ctx, requests.Name(name))).To(BeNil())
		},
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/action
		Entry("someone else ends the quarantine", v1alpha1.ReasonCancelled,
			"someone else ended the quarantine of the node"),
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/action-node-deleted
		Entry("the Node is deleted", v1alpha1.ReasonNodeDeleted, "the Node of the quarantine was deleted"),
	)

	// The stage records Cancelled and keeps its section, where fault-remediation removes the group from its
	// annotation; neither deletes the request, so a plugin that acts on it is not stopped (cancel.go).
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
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconciler_CancelledEventCleansAnnotation
		Entry("someone else ends the quarantine", v1alpha1.ReasonCancelled,
			"someone else ended the quarantine of the node"),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediating
		Entry("the quarantine stage releases the node", v1alpha1.ReasonUnquarantined,
			"the quarantine of the node ended"),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/drain succeeded belongs to node drainer
	It("leaves the conditions and the sections of the other stages as they wrote them", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		startedRemediation(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined, dcgmDiag)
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

	// An ended remediation keeps its condition and its section, where fault-remediation clears its state label
	// at the end of the session (ConditionRemediated: only Pending and InProgress become Cancelled).
	DescribeTable("writes nothing when no remediation is in progress",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string), reason string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			prepare(ctx, r, name)
			kept := requestsOf(ctx, name)

			if reason == v1alpha1.ReasonNodeDeleted {
				deleteNode(ctx, name)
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
		Entry("a remediation that a rule stopped, on a Node that is deleted", stoppedByRule,
			v1alpha1.ReasonNodeDeleted),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestDeletedNodeCancellationEventMarkedTerminal
	// The garbage collector of NVSentinel deletes the maintenance CR that the deleted Node owns; the stage deletes the
	// request that its Incident controls, so that a new Node with the name does not get its action.
	It("deletes the request of a remediation in progress when the Node of the quarantine was deleted",
		func(ctx SpecContext) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			deleteNode(ctx, name)
			endQuarantine(ctx, name, v1alpha1.ReasonNodeDeleted)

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

// stoppedByRule runs the pass of a stage whose rule stops the remediation of every failure: Stopped by the rule set.
func stoppedByRule(ctx context.Context, _ *Reconciler, name string) {
	policies, _ := loadPolicies(ctx, stopRule("hold", matchAll()))
	pass(ctx, newReconciler(policies), name)
	Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped, "Stopped by"))
}
