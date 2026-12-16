package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/datastore"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/remediation/revalidation"
)

// expectRevalidating checks that the Incident named name runs tests in one ValidationRequest that it controls, with
// the trigger Revalidation, and that the condition Revalidated waits for it.
func expectRevalidating(ctx context.Context, name string, tests ...string) *v1alpha1.ValidationRequest {
	incident := getIncident(ctx, name)

	targeting := validationRequestsOf(ctx, name)
	Expect(targeting).To(HaveLen(1))

	request := &targeting[0]
	Expect(request.Name).To(Equal(revalidation.Name(name)))
	Expect(request.Spec.Targets).To(Equal([]v1alpha1.ValidationTarget{{Name: name}}))
	Expect(request.Spec.Tests).To(Equal(tests))
	Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerRevalidation))
	Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

	Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, "Waiting for the ValidationRequest "+request.Name+" to run"))
	Expect(incident.Status.Revalidation).NotTo(BeNil())
	Expect(incident.Status.Revalidation.Request).To(Equal(request.Name))
	Expect(incident.Status.Revalidation.Tests).To(Equal(tests))
	Expect(incident.Status.Revalidation.StartTime.Equal(&request.CreationTimestamp)).To(BeTrue())

	return request
}

var _ = Describe("The revalidation of a node whose failures are resolved", func() {
	DescribeTable("creates the ValidationRequest of the tests that the quarantine kept, after a full drain",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string)) {
			r, _ := remediating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			prepare(ctx, r, name)

			resolveAll(ctx, name)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon
		Entry("a failure of the node", func(ctx context.Context, _ *Reconciler, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name, dcgmDiag)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationKeepsTaints/ValidationRequest created keeps taints
		Entry("a quarantine that only taints the node", func(ctx context.Context, _ *Reconciler, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{
				Tests:  []string{dcgmDiag},
				Taints: []v1alpha1.AppliedTaint{{Key: "example.com/failed", Effect: corev1.TaintEffectNoSchedule}},
			}, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenComponentResetEventFullyDrained
		Entry("the failure of a GPU, after a drain of the whole node", func(ctx context.Context, _ *Reconciler,
			name string) {
			createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset))
			quarantine(ctx, name, dcgmDiag)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/remediation failed after the drain
		Entry("a remediation that failed after the drain", func(ctx context.Context, r *Reconciler, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name, dcgmDiag)
			drain(ctx, name)
			request := startedRemediation(ctx, r, name)
			reportRemediation(ctx, request.Name,
				requestCondition(v1alpha1.ConditionSucceeded, metav1.ConditionFalse, "Failed", "The BMC did not answer"))
			pass(ctx, r, name)
			Expect(remediatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed))
		}),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// The quarantine stage keeps the tests of the rules that matched each failure, each once (pkg/quarantine); the
	// remediation stage runs them all in one ValidationRequest.
	It("waits until every failure is resolved, then runs each test that the quarantine kept", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset),
			gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset))
		quarantine(ctx, name, dcgmDiag, ncclTest)
		drain(ctx, name)
		request := startedRemediation(ctx, r, name)
		remediationSucceeded(ctx, request.Name)
		pass(ctx, r, name)

		setEntries(ctx, name, resolved(gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset)),
			gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset))
		pass(ctx, r, name)

		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		Expect(revalidatedOf(ctx, name)).To(BeNil())

		resolveAll(ctx, name)
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag, ncclTest)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	It("records Stopped, with no ValidationRequest, when no rule with tests matched a failure", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure)

		resolveAll(ctx, name)
		pass(ctx, r, name)

		incident := getIncident(ctx, name)
		Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "No rule of the RemediationPolicies with tests matched a failure of the quarantine"))
		Expect(incident.Status.Revalidation).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PartialDrain_NeverCreatesValidationRequest
	It("records Stopped, with no ValidationRequest, after a drain of one GPU", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-3", v1alpha1.ScopeDevice, reset))
		quarantine(ctx, name, dcgmDiag)
		drain(ctx, name, gpu("GPU-3"))

		resolveAll(ctx, name)
		pass(ctx, r, name)

		incident := getIncident(ctx, name)
		Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
			v1alpha1.ReasonStopped, "The drain moved only the pods of GPU GPU-3: the node gets no validation"))
		Expect(incident.Status.Revalidation).To(Equal(&v1alpha1.RevalidationStatus{Tests: []string{dcgmDiag}}))

		pass(ctx, r, name)

		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("records Stopped, with no ValidationRequest, when the drain did not complete",
		func(ctx SpecContext, record func(ctx context.Context, name string)) {
			r, _ := remediating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name, dcgmDiag)
			record(ctx, name)

			resolveAll(ctx, name)
			pass(ctx, r, name)

			Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped,
				"The drain of the node did not complete: it gets no validation"))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/no section of node-drainer
		Entry("no drain", func(context.Context, string) {}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a running drain
		Entry("a drain that runs", func(ctx context.Context, name string) {
			recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a failed drain
		// The drain stage of the prototype has no Failed drain: a drain that stops before its end is Cancelled.
		Entry("a drain that was cancelled", func(ctx context.Context, name string) {
			recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonCancelled)
		}),
	)

	DescribeTable("creates no ValidationRequest when the quarantine does not hold the node",
		func(ctx SpecContext, quarantined bool) {
			r, _ := remediating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)

			if quarantined {
				quarantine(ctx, name, dcgmDiag)
			}

			drain(ctx, name)

			if quarantined {
				endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined, dcgmDiag)
			}

			resolveAll(ctx, name)
			pass(ctx, r, name)

			Expect(revalidatedOf(ctx, name)).To(BeNil())
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a session that no longer holds the node
		Entry("a quarantine that the quarantine stage released", true),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/no section of fault-quarantine
		Entry("no quarantine", false),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	It("creates no ValidationRequest after someone else ended the quarantine", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		endQuarantine(ctx, name, v1alpha1.ReasonCancelled, dcgmDiag)
		pass(ctx, r, name)

		resolveAll(ctx, name)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterValidationRequest_CreatesOneRequest
	It("finds the ValidationRequest that a pass created before a crash, and creates no other", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)

		created, err := revalidation.NewClient(env.Client, env.Client, env.Scheme).Create(ctx, getIncident(ctx, name),
			revalidation.Name(name), []string{dcgmDiag})
		Expect(err).NotTo(HaveOccurred())

		pass(ctx, newReconciler(r.policies), name)

		Expect(expectRevalidating(ctx, name, dcgmDiag).UID).To(Equal(created.UID))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationFailureKeepsNodeQuarantined
	It("records nothing, and fails the pass, while the API server refuses the ValidationRequest", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)
		working := r.validations
		r.validations = revalidation.NewClient(refusedWritesClient(), env.Client, env.Scheme)

		_, err := reconcileOnce(ctx, r, name)

		Expect(apierrors.IsForbidden(err)).To(BeTrue())
		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

		r.validations = working
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a failed view
	It("creates no ValidationRequest when it cannot read the Incident again before the create", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)

		unstarted, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme})
		Expect(err).NotTo(HaveOccurred())
		r.store = datastore.NewKubernetesStore(unstarted, cached)

		_, err = r.remediateNode(ctx, getIncident(ctx, name))

		Expect(err).To(MatchError(ContainSubstring("failed to read the Incident " + name + " again")))
		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a drain of an earlier session
	// BUG: FullDrain (incident_helpers.go:101-107), which revalidate.go:77 reads, counts the drain that an earlier
	// quarantine of the Incident recorded, so the stage tests a node that nobody drained since someone ended its
	// quarantine. Its comment ports fault-quarantine, which validates a node "only when an event of its quarantine
	// session completed a full drain" (fullyDrainedInSession: records of another session do not count). The root is
	// in other stages: quarantine.go:103-104 quarantines the node again on an Incident that keeps the drain, and the
	// drain stage never drains again (drain.go:89-90). A fix needs a drain of the current quarantine, for example
	// FullDrain ignores a drain that started before the last transition of Quarantined to True.
	PIt("does not count the drain of an earlier quarantine of the Incident", func(ctx SpecContext) {
		r, _ := remediating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, nodeFailure(name, "NONE"))
		quarantine(ctx, name, dcgmDiag)
		recordDrain(ctx, name, time.Now().Add(-time.Hour), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		pass(ctx, r, name)

		// Someone uncordons the node, and the failure is resolved: the quarantine ends with no validation.
		endQuarantine(ctx, name, v1alpha1.ReasonCancelled, dcgmDiag)
		resolveAll(ctx, name)
		pass(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined, dcgmDiag)

		// A new failure quarantines the node again, and is resolved, with no drain since the uncordon.
		setEntries(ctx, name, nodeFailure(name, "NONE"))
		quarantine(ctx, name, dcgmDiag)
		resolveAll(ctx, name)
		pass(ctx, r, name)

		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The drain of the node did not complete"))
	})
})
