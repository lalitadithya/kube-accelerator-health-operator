package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// The specs of the end of a quarantine during a revalidation. The cancel of the revalidation ports endSession of
// fault-remediation, as the cancel of a remediation does.

var _ = Describe("The end of the quarantine of a node in revalidation", func() {
	// As in fault-remediation, the stage does not delete the request, so a test that runs can finish.
	DescribeTable("cancels a revalidation in progress, and keeps its request and its section",
		func(ctx SpecContext, reason, why string) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)

			endQuarantine(ctx, name, reason)
			pass(ctx, r, name)

			cancelled := revalidatedOf(ctx, name)
			Expect(cancelled).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
				"The revalidation is cancelled: "+why+". The stage no longer follows the ValidationRequest "+
					request.Name))
			Expect(cancelled.Message).NotTo(ContainSubstring("deleted it"))
			Expect(validationRequest(ctx, request.Name).UID).To(Equal(request.UID))
			Expect(getIncident(ctx, name).Status.Revalidation).To(And(HaveField("Request", request.Name),
				HaveField("Tests", []string{dcgmDiag})))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediating
		Entry("the quarantine stage releases the node", v1alpha1.ReasonUnquarantined,
			"the quarantine of the node ended"),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconciler_CancelledEventCleansAnnotation
	// fault-remediation cancels the session. Here the quarantine stage cordons the node again, so the stage follows the
	// request until it ends.
	It("follows the request of a revalidation in progress when someone uncordons the node", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)
		request := startedRevalidation(ctx, r, name)
		running := getIncident(ctx, name)

		uncordon(ctx, name)
		pass(ctx, r, name)
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion))

		setValidationPhase(ctx, request.Name, v1alpha1.ValidationPhaseSucceeded)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
	})

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestDeletedNodeCancellationEventMarkedTerminal
	// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
	// In NVSentinel, the garbage collector deletes the ValidationRequest of the deleted Node.
	PIt("deletes the request of a revalidation in progress when the Node of the quarantine was deleted",
		func(ctx SpecContext) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)
			deleteNode(ctx, name)
			endQuarantine(ctx, name, reasonNodeDeleted)

			pass(ctx, r, name)

			Expect(validationRequest(ctx, request.Name)).To(BeNil())
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
				"The revalidation is cancelled: the Node of the quarantine was deleted. The stage no longer follows "+
					"the ValidationRequest "+request.Name+", and deleted it"))
			cancelled := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(cancelled.ResourceVersion))
		})

	// A revalidation that ended keeps its condition and its section.
	DescribeTable("writes nothing when no revalidation is in progress",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string), reason string) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			prepare(ctx, r, name)

			if reason == reasonNodeDeleted {
				deleteNode(ctx, name)
			}

			endQuarantine(ctx, name, reason)
			ended := getIncident(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(ended.ResourceVersion))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation succeeded
		Entry("a revalidation that succeeded", func(ctx context.Context, r *Reconciler, name string) {
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)
			setValidationPhase(ctx, request.Name, v1alpha1.ValidationPhaseSucceeded)
			pass(ctx, r, name)
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/state label absent
		// The quarantine ends only at its release, so the entry records the release in place of a cancel.
		Entry("no revalidation", func(context.Context, *Reconciler, string) {}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/stopped-node-deleted
		// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
		PEntry("no revalidation, on a Node that is deleted", func(context.Context, *Reconciler, string) {},
			reasonNodeDeleted),
	)
})
