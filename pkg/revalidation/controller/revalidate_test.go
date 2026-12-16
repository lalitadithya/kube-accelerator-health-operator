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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
)

// expectRevalidating checks that the Incident named name controls one ValidationRequest of tests, with the trigger
// Revalidation. It also checks that the condition Revalidated waits for the request.
func expectRevalidating(ctx context.Context, name string, tests ...string) *v1alpha1.ValidationRequest {
	incident := getIncident(ctx, name)

	targeting := validationRequestsOf(ctx, name)
	Expect(targeting).To(HaveLen(1))

	request := &targeting[0]
	Expect(request.Name).To(Equal(requests.Name(name)))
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
	DescribeTable("creates the ValidationRequest of the tests that the stage kept, after a full drain",
		func(ctx SpecContext, prepare func(ctx context.Context, name string)) {
			r := revalidating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			prepare(ctx, name)

			resolveAll(ctx, name)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon
		Entry("a failure of the node", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationKeepsTaints/ValidationRequest created keeps taints
		Entry("a quarantine that only taints the node", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{
				Taints: []v1alpha1.AppliedTaint{{Key: "example.com/failed", Effect: corev1.TaintEffectNoSchedule}},
			}, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenComponentResetEventFullyDrained
		Entry("the failure of a GPU, after a drain of the whole node", func(ctx context.Context, name string) {
			createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset))
			quarantine(ctx, name)
			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/remediation failed after the drain
		Entry("a remediation that failed after the drain", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)
			recordRemediation(ctx, name, v1alpha1.ReasonFailed)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon
		Entry("a quarantine whose release waits for the validation", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)
			pauseQuarantine(ctx, name)
		}),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// The stage runs the tests of every failure in one ValidationRequest.
	It("waits until every failure is resolved, then runs each test that the stage kept", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset),
			gpuFailure("GPU-1", v1alpha1.ScopeDevice, reset))
		quarantine(ctx, name)
		drain(ctx, name)
		keepTests(ctx, name, dcgmDiag, ncclTest)
		recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)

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
		r := revalidating(ctx)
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
		r := revalidating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-3", v1alpha1.ScopeDevice, reset))
		quarantine(ctx, name)
		drain(ctx, name, gpu("GPU-3"))
		keepTests(ctx, name, dcgmDiag)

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
			r := revalidating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			keepTests(ctx, name, dcgmDiag)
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
		// The drain stage has no Failed drain: a drain that stops early records Cancelled.
		Entry("a drain that was cancelled", func(ctx context.Context, name string) {
			recordDrain(ctx, name, time.Now(), metav1.ConditionFalse, v1alpha1.ReasonCancelled)
		}),
	)

	DescribeTable("creates no ValidationRequest when the quarantine does not hold the node",
		func(ctx SpecContext, quarantined bool) {
			r := revalidating(ctx)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)

			if quarantined {
				quarantine(ctx, name)
			}

			drain(ctx, name)
			keepTests(ctx, name, dcgmDiag)

			if quarantined {
				endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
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
	// The tests stay in the revalidation section. fault-quarantine discards its validation annotation instead.
	It("creates no ValidationRequest after someone else ended the quarantine", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		endQuarantine(ctx, name, v1alpha1.ReasonCancelled)
		pass(ctx, r, name)

		resolveAll(ctx, name)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("waits while the remediation stage has a remediation Pending or InProgress, and then validates",
		func(ctx SpecContext, reason string) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			recordRemediation(ctx, name, reason)
			resolveAll(ctx, name)

			pass(ctx, r, name)

			Expect(revalidatedOf(ctx, name)).To(BeNil())
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

			// The remediation stage cancels the remediation of the resolved Incident.
			recordRemediation(ctx, name, v1alpha1.ReasonCancelled)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/still draining
		// fault-quarantine waits for a drain that runs. The stage also waits for a remediation that runs.
		Entry("Pending", v1alpha1.ReasonPending),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/still draining
		Entry("InProgress", v1alpha1.ReasonInProgress),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterValidationRequest_CreatesOneRequest
	It("finds the ValidationRequest that a pass created before a crash, and creates no other", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)

		created, err := requests.NewClient(env.Client, env.Client, env.Scheme).Create(ctx, getIncident(ctx, name),
			requests.Name(name), []string{dcgmDiag})
		Expect(err).NotTo(HaveOccurred())

		pass(ctx, newReconciler(r.tests), name)

		Expect(expectRevalidating(ctx, name, dcgmDiag).UID).To(Equal(created.UID))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationFailureKeepsNodeQuarantined
	It("records nothing, and fails the pass, while the API server refuses the ValidationRequest", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)
		working := r.validations
		r.validations = requests.NewClient(refusedWritesClient(), env.Client, env.Scheme)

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
		r := revalidating(ctx)
		name := drainedNode(ctx, rebootFailure, dcgmDiag)
		resolveAll(ctx, name)

		unstarted, err := cache.New(env.Config, cache.Options{Scheme: env.Scheme})
		Expect(err).NotTo(HaveOccurred())
		r.store = datastore.NewKubernetesStore(unstarted, cached)

		_, err = r.revalidateNode(ctx, getIncident(ctx, name))

		Expect(err).To(MatchError(ContainSubstring("failed to read the Incident " + name + " again")))
		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("records the end of its ValidationRequest",
		func(ctx SpecContext, end func(ctx context.Context, request string), status metav1.ConditionStatus,
			reason, message string) {
			r := revalidating(ctx)
			name := drainedNode(ctx, rebootFailure, dcgmDiag)
			resolveAll(ctx, name)
			request := startedRevalidation(ctx, r, name)

			end(ctx, request.Name)
			pass(ctx, r, name)

			Expect(revalidatedOf(ctx, name)).To(beCondition(status, reason, message))
			Expect(getIncident(ctx, name).Status.Revalidation).To(HaveField("Request", request.Name))
		},
		// NVSentinel: tests/smoke_test.go: TestFatalHealthEvent: ValidationRequest reaches Succeeded
		Entry("a request that succeeded", func(ctx context.Context, request string) {
			setValidationPhase(ctx, request, v1alpha1.ValidationPhaseSucceeded)
		}, metav1.ConditionTrue, v1alpha1.ReasonSucceeded, "The node passed "+dcgmDiag+" in the ValidationRequest"),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check fails a request that completes from Pending when the node is not ready at release
		Entry("a request that failed", func(ctx context.Context, request string) {
			setValidationPhase(ctx, request, v1alpha1.ValidationPhaseFailed, v1alpha1.ValidationResult{
				Target: "node", Test: dcgmDiag, Outcome: v1alpha1.ValidationOutcomeFailed, Message: "XID 79"})
		}, metav1.ConditionFalse, v1alpha1.ReasonFailed, dcgmDiag+" Failed: XID 79"),
		// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
		Entry("a request that someone deleted", func(ctx context.Context, request string) {
			Expect(env.Client.Delete(ctx, &v1alpha1.ValidationRequest{ObjectMeta: metav1.ObjectMeta{Name: request}})).
				To(Succeed())
		}, metav1.ConditionFalse, v1alpha1.ReasonStopped, "is gone: the node gets no validation"),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a drain of an earlier session
	// BUG: FullDrain counts the drain of an earlier quarantine, so the stage tests a node that nobody drained since
	// someone ended its quarantine. fullyDrainedInSession of fault-quarantine counts only a drain of the current
	// session. The root is in other stages: quarantineIncident quarantines the node again on the same Incident, and
	// drainNode never drains again. A fix: FullDrain ignores a drain that started before the last transition of
	// Quarantined to True.
	PIt("does not count the drain of an earlier quarantine of the Incident", func(ctx SpecContext) {
		r := revalidating(ctx)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, nodeFailure(name, "NONE"))
		quarantine(ctx, name)
		recordDrain(ctx, name, time.Now().Add(-time.Hour), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
		keepTests(ctx, name, dcgmDiag)
		pass(ctx, r, name)

		// Someone uncordons the node, then the router resolves the failure: the quarantine ends with no validation.
		endQuarantine(ctx, name, v1alpha1.ReasonCancelled)
		resolveAll(ctx, name)
		pass(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)

		// A new failure quarantines the node again, and the router resolves it with no drain since the uncordon.
		setEntries(ctx, name, nodeFailure(name, "NONE"))
		quarantine(ctx, name)
		resolveAll(ctx, name)
		pass(ctx, r, name)

		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"The drain of the node did not complete"))
	})
})
