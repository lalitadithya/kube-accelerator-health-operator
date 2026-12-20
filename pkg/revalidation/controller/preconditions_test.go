package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The end of the quarantine of a node in revalidation", func() {
	DescribeTable("keeps a revalidation in progress, its request and its section when the quarantine ends",
		func(ctx SpecContext, reason string) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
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

	It("stops a decided revalidation before its ValidationRequest with no record, and creates no request",
		func(ctx SpecContext) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
			decision := decideOnce(ctx, r, name)

			markDeleted(ctx, name)
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, name).ResourceVersion

			pass(ctx, r, name)
			pass(ctx, r, name)

			stopped := getIncident(ctx, name)
			Expect(stopped.ResourceVersion).To(Equal(ended))
			Expect(conditionOf(stopped, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
				v1alpha1.ReasonInProgress), "the condition of the decision stays")
			Expect(stopped.Status.Revalidation).To(Equal(decision), "the section stays")
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		})

	PDescribeTable("decides once again after the end of a quarantine and a failure that opens again, and then "+
		"validates the node",
		func(ctx SpecContext, reopen func(ctx context.Context, r *Reconciler, name string)) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
			first := decideOnce(ctx, r, name)
			pass(ctx, r, name)
			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			pass(ctx, r, name)
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))

			reopen(ctx, r, name)
			resolveAll(ctx, name)
			remediated(ctx, name)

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
				remediated(ctx, name)
				pass(ctx, r, name)
				quarantine(ctx, name)
				pass(ctx, r, name)
			}),
		Entry("the quarantine holds the node again before a pass reads the open failure",
			func(ctx context.Context, r *Reconciler, name string) {
				setEntries(ctx, name, rebootFailure(name)...)
				remediated(ctx, name)
				quarantine(ctx, name)
				pass(ctx, r, name)
			}),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconciler_CancelledEventCleansAnnotation
	It("follows the request of a revalidation in progress when someone uncordons the node", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		request := startedRevalidation(ctx, r, name)
		running := getIncident(ctx, name)

		uncordon(ctx, name)
		pass(ctx, r, name)
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(running.ResourceVersion))

		setValidationPhase(ctx, request.Name, v1alpha1.ValidationPhaseSucceeded)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
	})

	DescribeTable("writes nothing when no revalidation is in progress",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string), reason string) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			prepare(ctx, r, name)

			endQuarantine(ctx, name, reason)
			ended := getIncident(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(ended.ResourceVersion))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation succeeded
		Entry("a revalidation that succeeded", func(ctx context.Context, r *Reconciler, name string) {
			resolveAll(ctx, name)
			remediated(ctx, name)
			request := startedRevalidation(ctx, r, name)
			setValidationPhase(ctx, request.Name, v1alpha1.ValidationPhaseSucceeded)
			pass(ctx, r, name)
			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))
		}, v1alpha1.ReasonUnquarantined),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/state label absent
		Entry("no revalidation", func(context.Context, *Reconciler, string) {}, v1alpha1.ReasonUnquarantined),
	)
})
