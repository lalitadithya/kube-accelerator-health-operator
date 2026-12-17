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

// The specs of the end of a quarantine during a revalidation. fault-remediation cancels the session in endSession.
// Here the stage stops with no record, as the remediation stage does.

var _ = Describe("The end of the quarantine of a node in revalidation", func() {
	// The revalidation keeps its section and its condition InProgress. As in fault-remediation, the stage does not
	// delete the request, so a test that runs can finish.
	DescribeTable("stops a revalidation in progress with no record, and keeps its request and its section",
		func(ctx SpecContext, reason string) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)
			running := getIncident(ctx, name)

			endQuarantine(ctx, name, reason)
			ended := getIncident(ctx, name).ResourceVersion
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(incident.ResourceVersion).To(Equal(ended), "the stage records nothing")
			Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).
				To(Equal(conditionOf(running, v1alpha1.ConditionRevalidated)))
			Expect(validationRequest(ctx, request.Name).UID).To(Equal(request.UID))
			Expect(incident.Status.Revalidation).To(Equal(running.Status.Revalidation))
			Expect(incident.Status.Revalidation).To(And(HaveField("Request", request.Name),
				HaveField("Tests", []string{dcgmDiag})))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediating
		Entry("the quarantine stage releases the node", v1alpha1.ReasonUnquarantined),
	)

	// The end of the quarantine also stops a decision whose request step 4 did not create. A revalidation holds the
	// release of the quarantine, so only the deletion of the Incident ends it. The passes record nothing, and create no
	// request.
	It("stops a decided revalidation before its ValidationRequest with no record, and creates no request",
		func(ctx SpecContext) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			decision := decideOnce(ctx, r, name)

			markDeleted(ctx, name)
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, name).ResourceVersion

			pass(ctx, r, name)
			pass(ctx, r, name)

			stopped := getIncident(ctx, name)
			Expect(stopped.ResourceVersion).To(Equal(ended))
			Expect(conditionOf(stopped, v1alpha1.ConditionRevalidated)).To(BeNil())
			Expect(stopped.Status.Revalidation).To(Equal(decision), "the section stays")
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		})

	// A failure that opens again after the end of a quarantine gives one new decision at its resolution. The next
	// passes keep it, and validate the node.
	// BUG: the removal of the Cancelled condition. The end of the quarantine stops the revalidation with no record, so
	// it keeps its section and the condition InProgress. When the quarantine holds the node again, the stage goes on
	// with the recorded decision, its start time and its request. The fix: decide again when the decision is older
	// than the last change of Quarantined to True, with a new request name.
	PDescribeTable("decides once again after the end of a quarantine and a failure that opens again, and then "+
		"validates the node",
		func(ctx SpecContext, reopen func(ctx context.Context, r *Reconciler, name string)) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			first := decideOnce(ctx, r, name)
			pass(ctx, r, name)
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			pass(ctx, r, name)
			// The end of the quarantine stops the revalidation with no record.
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

			reopen(ctx, r, name)
			resolveAll(ctx, name)

			// The decision write keeps the condition of the earlier revalidation.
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
		// The stage decides again also when no pass reads the open failure before the new quarantine.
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
	// In NVSentinel, the garbage collector deletes the ValidationRequest of the deleted Node. The stage records nothing.
	PIt("deletes the request of a revalidation in progress when the Node of the quarantine was deleted",
		func(ctx SpecContext) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)
			running := revalidatedOf(ctx, name)
			Expect(env.Client.Delete(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}})).To(Succeed())
			endQuarantine(ctx, name, reasonNodeDeleted)
			ended := getIncident(ctx, name).ResourceVersion

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(validationRequest(ctx, request.Name)).To(BeNil())
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(ended))
			Expect(revalidatedOf(ctx, name)).To(Equal(running))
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
