package controller

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

var _ = Describe("The end of the quarantine of a remediated node", func() {
	// NVSentinel: fault-remediation/pkg/reconciler/stop_e2e_test.go: TestStopRule_CancellationKeepsStopNotRemediated/action
	It("creates the request of a Pending remediation when someone uncordons the node", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)
		decideOnce(ctx, r, name)

		uncordon(ctx, name)
		pass(ctx, r, name)

		Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonInProgress))
		Expect(remediationRequest(ctx, stage.RequestName(name))).NotTo(BeNil())
	})

	DescribeTable("keeps a remediation in progress and its request when the quarantine ends",
		func(ctx SpecContext, reason string) {
			r, _ := remediating(ctx)
			name := drainedNode(ctx, rebootFailure)
			request := startedRemediation(ctx, r, name)
			running := getIncident(ctx, name)

			endQuarantine(ctx, name, reason)
			ended := getIncident(ctx, name).ResourceVersion
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(incident.ResourceVersion).To(Equal(ended), "the stage records nothing")
			Expect(conditionOf(incident, v1alpha1.ConditionRemediated)).
				To(Equal(conditionOf(running, v1alpha1.ConditionRemediated)))
			Expect(incident.Status.Remediation).To(Equal(running.Status.Remediation))
			Expect(remediationRequest(ctx, request.Name).UID).To(Equal(request.UID))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediating
		Entry("the quarantine stage releases the node", v1alpha1.ReasonUnquarantined),
	)

	// NVSentinel: fault-remediation/pkg/reconciler/reconciler_e2e_test.go: TestReconciler_CancelledEventCleansAnnotation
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
		Expect(after.ResourceVersion).To(Equal(before.ResourceVersion))
		Expect(conditionOf(after, v1alpha1.ConditionRemediated)).
			To(Equal(conditionOf(before, v1alpha1.ConditionRemediated)))
		Expect(conditionOf(after, v1alpha1.ConditionDrained)).To(Equal(conditionOf(before, v1alpha1.ConditionDrained)))
		Expect(after.Status.Drain).To(Equal(before.Status.Drain))
		Expect(conditionOf(after, v1alpha1.ConditionQuarantined)).
			To(Equal(conditionOf(before, v1alpha1.ConditionQuarantined)))
		Expect(after.Status.Quarantine).To(Equal(before.Status.Quarantine))
	})

	DescribeTable("writes nothing when the quarantine ends after the remediation",
		func(ctx SpecContext, prepare func(ctx context.Context, name string) *Reconciler) {
			name := drainedNode(ctx, rebootFailure)
			r := prepare(ctx, name)
			kept := requestsOf(ctx, name)

			endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, name)

			pass(ctx, r, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(ended.ResourceVersion))
			Expect(requestsOf(ctx, name)).To(Equal(kept))
		},
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation succeeded
		Entry("a remediation that succeeded", func(ctx context.Context, name string) *Reconciler {
			r, _ := remediating(ctx)
			request := startedRemediation(ctx, r, name)
			remediationSucceeded(ctx, request.Name)
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded))

			return r
		}),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation failed
		Entry("a remediation that failed", func(ctx context.Context, name string) *Reconciler {
			r, _ := remediating(ctx)
			request := startedRemediation(ctx, r, name)
			reportRemediation(ctx, request.Name,
				requestCondition(v1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Failed", "The BMC did not answer"))
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed))

			return r
		}),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/remediation stopped
		Entry("a remediation that a rule stopped", stoppedByRule),
		// NVSentinel: fault-remediation/pkg/reconciler/reconciler_test.go: TestHandleCancellationEvent_StateLabelOwnership_ClearsOnlyFaultRemediationLabels/state label absent
		Entry("no remediation: the failures were resolved before it",
			func(ctx context.Context, name string) *Reconciler {
				r, _ := remediating(ctx)
				resolveAll(ctx, name)
				catchUp(ctx, name)
				pass(ctx, r, name)
				Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonSkipped))
				Expect(getIncident(ctx, name).Status.Remediation).To(BeNil())

				return r
			}),
	)
})

// stoppedByRule returns a reconciler whose rule stops every remediation, and checks that a pass writes nothing.
func stoppedByRule(ctx context.Context, name string) *Reconciler {
	policies, _ := loadPolicies(ctx, stopRule("hold", matchAll()))
	r := newReconciler(policies)
	before := getIncident(ctx, name)
	pass(ctx, r, name)
	Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))

	return r
}
