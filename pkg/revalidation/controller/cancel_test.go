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

	// The end of the quarantine also cancels a decision whose request step 4 did not create. The next passes write
	// nothing, and create no request.
	It("cancels a decided revalidation before its ValidationRequest, and creates no request", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)
		decision := decideOnce(ctx, r, name)

		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
		pass(ctx, r, name)

		cancelled := getIncident(ctx, name)
		Expect(conditionOf(cancelled, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
			v1alpha1.ReasonCancelled, "The revalidation is cancelled: the quarantine of the node ended"))
		kept := decision.DeepCopy()
		kept.ObservedGeneration = 0
		Expect(cancelled.Status.Revalidation).To(Equal(kept), "the cancel keeps the section, with no generation")

		pass(ctx, r, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(cancelled.ResourceVersion))
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	// After a cancel, a failure that opens again and its resolution give exactly one new decision. The next passes keep
	// it, with no new start time and no loop of writes. Then the stage validates the node again.
	DescribeTable("decides once again after a cancel and a failure that opens again, and then validates the node",
		func(ctx SpecContext, reopen func(ctx context.Context, r *Reconciler, name string)) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			first := decideOnce(ctx, r, name)
			pass(ctx, r, name)
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			pass(ctx, r, name)
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonCancelled))

			reopen(ctx, r, name)
			resolveAll(ctx, name)

			// The decision write keeps the condition Cancelled.
			decision := decideOnce(ctx, r, name)
			Expect(decision.ObservedGeneration).To(BeNumerically(">", first.ObservedGeneration))

			pass(ctx, r, name)

			running := getIncident(ctx, name)
			Expect(conditionOf(running, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress, "Waiting for the ValidationRequest "+stage.RequestName(name)))
			Expect(running.Status.Revalidation).To(Equal(decision), "no new decision")

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion), "no write")

			setValidationPhase(ctx, stage.RequestName(name), v1alpha1.ValidationPhaseSucceeded)
			pass(ctx, r, name)

			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		},
		Entry("a pass reads the open failure before the quarantine holds the node again",
			func(ctx context.Context, r *Reconciler, name string) {
				setEntries(ctx, name, rebootFailure(name)...)
				pass(ctx, r, name)
				quarantine(ctx, name)
				pass(ctx, r, name)
			}),
		// The end of the quarantine changes no generation. The cancel clears the generation of the decision, so the stage
		// decides again also when no pass reads the open failure before the new quarantine.
		Entry("the quarantine holds the node again before a pass reads the open failure",
			func(ctx context.Context, r *Reconciler, name string) {
				setEntries(ctx, name, rebootFailure(name)...)
				quarantine(ctx, name)
				pass(ctx, r, name)
			}),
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
			Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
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
				Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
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
