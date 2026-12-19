package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/kubeclient"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/revalidation/requests"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// expectRevalidating checks that the Incident named name controls one ValidationRequest of tests, with the trigger
// Revalidation. It also checks that the condition Revalidated waits for the request. The section keeps the decision
// of the current generation, which comes before the request.
func expectRevalidating(ctx context.Context, name string, tests ...string) *v1alpha1.ValidationRequest {
	incident := getIncident(ctx, name)

	targeting := validationRequestsOf(ctx, name)
	Expect(targeting).To(HaveLen(1))

	request := &targeting[0]
	Expect(request.Name).To(Equal(stage.RequestName(name)))
	Expect(request.Spec.Targets).To(Equal([]v1alpha1.ValidationTarget{{Name: name}}))
	Expect(request.Spec.Tests).To(Equal(tests))
	Expect(request.Spec.Trigger).To(Equal(v1alpha1.ValidationTriggerRevalidation))
	Expect(metav1.IsControlledBy(request, incident)).To(BeTrue())

	Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(beCondition(metav1.ConditionFalse,
		v1alpha1.ReasonInProgress, "Waiting for the ValidationRequest "+request.Name+" to run"))
	Expect(incident.Status.Revalidation).NotTo(BeNil())
	Expect(incident.Status.Revalidation.Request).To(Equal(request.Name))
	Expect(incident.Status.Revalidation.Tests).To(Equal(tests))
	Expect(incident.Status.Revalidation.StartTime).NotTo(BeNil())
	Expect(incident.Status.Revalidation.StartTime.After(request.CreationTimestamp.Time)).To(BeFalse())
	Expect(incident.Status.Revalidation.ObservedGeneration).To(Equal(incident.Generation))

	return request
}

var _ = Describe("The revalidation of a node whose failures are resolved", func() {
	DescribeTable("creates the ValidationRequest of the tests of the rule after a remediation that succeeded",
		func(ctx SpecContext, prepare func(ctx context.Context, name string)) {
			r := revalidating(ctx, dcgmDiag)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			prepare(ctx, name)

			resolveAll(ctx, name)
			remediated(ctx, name)
			decideOnce(ctx, r, name)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon
		Entry("a failure of the node", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationKeepsTaints/ValidationRequest created keeps taints
		Entry("a quarantine that only taints the node", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{
				Taints: []v1alpha1.AppliedTaint{{Key: "example.com/failed", Effect: corev1.TaintEffectNoSchedule}},
			}, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenComponentResetEventFullyDrained
		// The failure of a GPU needs only a partial drain. A failure of the node in the same Incident needs the whole
		// node, so the drain moved its pods.
		Entry("the failure of a GPU, with a failure of the node", func(ctx context.Context, name string) {
			createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset), nodeFailure(name, reboot))
			quarantine(ctx, name)
			drain(ctx, name)
		}),
		// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_positive_test.go: TestNodeStoreLoop_FullDrainRecord_CreatesValidationRequestAndKeepsCordon
		Entry("a quarantine whose release waits for the validation", func(ctx context.Context, name string) {
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			drain(ctx, name)
			pauseQuarantine(ctx, name)
		}),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreatedWhenEventDrained
	// The stage runs all the tests of the rule in one ValidationRequest. It writes nothing while a failure is open.
	It("waits until every failure is resolved, then runs each test of the rule", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag, ncclTest)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset), nodeFailure(name, reboot))
		quarantine(ctx, name)
		drain(ctx, name)
		recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)

		setEntries(ctx, name, resolved(gpuFailure("GPU-0", v1alpha1.ScopeDevice, reset)), nodeFailure(name, reboot))
		remediated(ctx, name)
		open := getIncident(ctx, name)
		pass(ctx, r, name)

		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(open.ResourceVersion), "the stage decides nothing")
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		Expect(revalidatedOf(ctx, name)).To(BeNil())

		resolveAll(ctx, name)
		remediated(ctx, name)
		decideOnce(ctx, r, name)
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag, ncclTest)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenNoRuleSetMatches
	// The pipeline stops at the validation: the quarantine stage does not release the node.
	It("writes nothing, and creates no ValidationRequest, when no rule has a revalidation section",
		func(ctx SpecContext) {
			r := newReconciler(loadTests(ctx))
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
			before := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_never_test.go: TestNodeStoreLoop_PartialDrain_NeverCreatesValidationRequest
	// The stage differs on purpose: the quarantine stage releases a node only after its validation, or when no
	// validation is configured. So a node that the rules give tests gets its validation also after a drain of one GPU.
	It("validates the node after a drain of one GPU, with the tests of the rule", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, gpuFailure("GPU-3", v1alpha1.ScopeDevice, reset))
		quarantine(ctx, name)
		drain(ctx, name, gpu("GPU-3"))

		resolveAll(ctx, name)
		remediated(ctx, name)
		decideOnce(ctx, r, name)
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag)
	})

	// The stage reads the remediation only through the condition Remediated. A remediation that the resolution skipped
	// gives no validation: the condition is Skipped, and the quarantine stage then releases the node.
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/no section of node-drainer
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a running drain
	// The stage differs on purpose: it reads no drain section, and has no rule of a full drain.
	DescribeTable("records Skipped, with no ValidationRequest, after a remediation that the resolution skipped",
		func(ctx SpecContext, drained func(ctx context.Context, name string)) {
			r := revalidating(ctx, dcgmDiag)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)
			quarantine(ctx, name)
			resolveAll(ctx, name)
			pauseQuarantine(ctx, name)
			drained(ctx, name)
			skippedRemediation(ctx, name)

			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(And(
				beCondition(metav1.ConditionFalse, v1alpha1.ReasonSkipped,
					"The failures of the node were resolved before their repair: the node gets no validation"),
				HaveField("ObservedGeneration", incident.Generation)))
			Expect(incident.Status.Revalidation).To(BeNil())
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

			pass(ctx, r, name)
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(incident.ResourceVersion), "the condition stays")
		},
		Entry("after a drain of the whole node that ended after the resolution",
			func(ctx context.Context, name string) { drain(ctx, name) }),
		Entry("after a drain that the resolution skipped", func(ctx context.Context, name string) {
			incident := getIncident(ctx, name)
			Expect(record(ctx, incident, drainStage, &v1alpha1.IncidentStatus{},
				v1alpha1.StageCondition(incident, v1alpha1.ConditionDrained, metav1.ConditionFalse,
					v1alpha1.ReasonSkipped, "set by the spec"))).To(Succeed())
		}),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/remediation failed after the drain
	// The stage differs on purpose: a remediation that failed gives no validation and no release. The condition Failed
	// holds the quarantine until someone deletes the Incident.
	It("records Failed, with no ValidationRequest, after a remediation that failed", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		recordRemediation(ctx, name, v1alpha1.ReasonFailed)
		resolveAll(ctx, name)
		remediated(ctx, name)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed,
			"The remediation of the node failed: it gets no validation, and the quarantine holds it"))
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

		failed := getIncident(ctx, name).ResourceVersion
		pass(ctx, r, name)
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(failed), "the condition stays")
	})

	// The stage reads the quarantine through no condition. The drain stage writes nothing while the quarantine does
	// not hold the node, so the remediation stage records no condition Remediated. The stage then writes nothing.
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a session that no longer holds the node
	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/no section of fault-quarantine
	DescribeTable("writes nothing, and creates no ValidationRequest, when the quarantine does not hold the node",
		func(ctx SpecContext, quarantined bool) {
			r := revalidating(ctx, dcgmDiag)
			name := uniqueName("node")
			createNode(ctx, name, nil)
			createIncident(ctx, name, rebootFailure(name)...)

			if quarantined {
				quarantine(ctx, name)
				endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)
			}

			resolveAll(ctx, name)
			before := getIncident(ctx, name)
			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(before.ResourceVersion))
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
		},
		Entry("a quarantine that the quarantine stage released", true),
		Entry("no quarantine", false),
	)

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestSkippedWhenManuallyUncordoned
	// fault-quarantine skips the validation of a node that someone uncordoned. Here the quarantine stage cordons the
	// node again, so the stage validates the node.
	It("creates the ValidationRequest after someone uncordons the node", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		uncordon(ctx, name)
		pass(ctx, r, name)

		resolveAll(ctx, name)
		remediated(ctx, name)
		decideOnce(ctx, r, name)
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag)
	})

	DescribeTable("creates no ValidationRequest for an Incident that is being deleted",
		func(ctx SpecContext, prepare func(ctx context.Context, r *Reconciler, name string)) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
			prepare(ctx, r, name)
			before := revalidatedOf(ctx, name)

			markDeleted(ctx, name)
			deleted := getIncident(ctx, name)
			pass(ctx, r, name)

			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
			Expect(revalidatedOf(ctx, name)).To(Equal(before))
			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(deleted.ResourceVersion), "the stage decides nothing")
		},
		Entry("the first request", func(context.Context, *Reconciler, string) {}),
		// Step 4 creates the request of a decision in the next pass.
		Entry("the request of a decision", func(ctx context.Context, r *Reconciler, name string) {
			decideOnce(ctx, r, name)
		}),
		Entry("a request that is gone", func(ctx context.Context, r *Reconciler, name string) {
			Expect(env.Client.Delete(ctx, startedRevalidation(ctx, r, name))).To(Succeed())
		}),
	)

	DescribeTable("waits while the remediation stage has a remediation in progress, and then validates",
		func(ctx SpecContext, reason string) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			recordRemediation(ctx, name, reason)
			resolveAll(ctx, name)
			remediated(ctx, name)
			waiting := getIncident(ctx, name)

			pass(ctx, r, name)

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the stage decides nothing")
			Expect(revalidatedOf(ctx, name)).To(BeNil())
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

			// The remediation stage records the end of the request of the resolved Incident.
			recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)
			decideOnce(ctx, r, name)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
		},
		// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationWhenNoEventIsLeftInStoreFollowsTheNodeState/still draining
		// fault-quarantine waits for a drain that runs. The stage also waits for a remediation that runs.
		Entry("InProgress", v1alpha1.ReasonInProgress),
	)

	// Each link of the chain: the stage acts on a change of the spec only after the remediation stage recorded the new
	// generation. It reads no section of the remediation stage.
	It("waits after a change of the spec until the condition Remediated has the new generation, then validates",
		func(ctx SpecContext) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)
			resolveAll(ctx, name)
			waiting := getIncident(ctx, name)
			Expect(stage.CaughtUp(waiting, v1alpha1.ConditionRemediated)).To(BeFalse())

			for range 2 {
				pass(ctx, r, name)
			}

			Expect(getIncident(ctx, name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the stage waits")
			Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

			remediated(ctx, name)
			decideOnce(ctx, r, name)
			pass(ctx, r, name)

			expectRevalidating(ctx, name, dcgmDiag)
			Expect(revalidatedOf(ctx, name)).To(HaveField("ObservedGeneration", waiting.Generation))
		})

	// A revalidation that ended is final. The stage records its condition again for each new generation, so the
	// quarantine stage reads the current outcome at the release.
	// BUG: next iteration: drain escalation and multiple faults. The stage writes nothing while a failure is open. So
	// the condition keeps the generation of the first resolution until the failure that opens again ends.
	PIt("records the end of a revalidation again for each new generation", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		request := startedRevalidation(ctx, r, name)
		setValidationPhase(ctx, request.Name, v1alpha1.ValidationPhaseFailed)
		pass(ctx, r, name)
		failed := revalidatedOf(ctx, name)
		Expect(failed).To(beCondition(metav1.ConditionFalse, v1alpha1.ReasonFailed))

		// A failure opens again, and ends again.
		for _, change := range []func(){
			func() { setEntries(ctx, name, rebootFailure(name)...) },
			func() { resolveAll(ctx, name) },
		} {
			change()
			remediated(ctx, name)
			pass(ctx, r, name)

			incident := getIncident(ctx, name)
			Expect(conditionOf(incident, v1alpha1.ConditionRevalidated)).To(And(HaveField("Reason", failed.Reason),
				HaveField("Message", failed.Message), HaveField("ObservedGeneration", incident.Generation)))
		}

		Expect(validationRequestsOf(ctx, name)).To(HaveLen(1), "no new validation")
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_crash_test.go: TestNodeStoreLoop_CrashAfterValidationRequest_CreatesOneRequest
	It("finds the ValidationRequest that a pass created before a crash, and creates no other", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		decideOnce(ctx, r, name)

		// The pass after the decision creates the request, and the controller stops before step 5.
		created, err := requests.NewClient(env.Client, env.Client, env.Scheme).Create(ctx, getIncident(ctx, name),
			stage.RequestName(name), []string{dcgmDiag})
		Expect(err).NotTo(HaveOccurred())

		pass(ctx, newReconciler(r.policies), name)

		Expect(expectRevalidating(ctx, name, dcgmDiag).UID).To(Equal(created.UID))
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/reconciler_e2e_test.go: TestE2E_ValidationRequestCreationFailureKeepsNodeQuarantined
	It("records nothing, and fails the pass, while the API server refuses the ValidationRequest", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		decideOnce(ctx, r, name)
		decided := getIncident(ctx, name)
		working := r.validations
		r.validations = requests.NewClient(refusedWritesClient(), env.Client, env.Scheme)

		_, err := reconcileOnce(ctx, r, name)

		Expect(apierrors.IsForbidden(err)).To(BeTrue())
		Expect(getIncident(ctx, name).ResourceVersion).To(Equal(decided.ResourceVersion))
		Expect(revalidatedOf(ctx, name)).To(Equal(conditionOf(decided, v1alpha1.ConditionRevalidated)),
			"the condition InProgress of the decision stays")
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())

		r.validations = working
		pass(ctx, r, name)

		expectRevalidating(ctx, name, dcgmDiag)
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a failed view
	It("creates no ValidationRequest when it cannot read the Incident again before the create", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)

		options := CacheOptions()
		options.Scheme = env.Scheme
		unstarted, err := cache.New(env.Config, options)
		Expect(err).NotTo(HaveOccurred())
		r.client, err = client.New(env.Config, client.Options{Scheme: env.Scheme,
			Cache: &client.CacheOptions{Reader: unstarted}})
		Expect(err).NotTo(HaveOccurred())

		// The format: the pass reads the Incident once, in Reconcile, and a failed read fails the pass.
		_, err = r.Reconcile(ctx, reconcile.Request{NamespacedName: types.NamespacedName{Name: name}})

		Expect(err).To(MatchError(ContainSubstring("the cache is not started")))
		Expect(revalidatedOf(ctx, name)).To(BeNil())
		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})

	DescribeTable("records the end of its ValidationRequest",
		func(ctx SpecContext, end func(ctx context.Context, request string), status metav1.ConditionStatus,
			reason, message string) {
			r := revalidating(ctx, dcgmDiag)
			name := drainedNode(ctx, rebootFailure)
			resolveAll(ctx, name)
			remediated(ctx, name)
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
	)

	// NVSentinel: lifecycle-manager/internal/controller/validationrequest_release_envtest_test.go: Validation release readiness check releases the gate when the last request is deleted and the node is ready
	// The lifecycle-manager releases the node. Here the stage creates the request again, and the node waits for it.
	It("creates its ValidationRequest again when someone deletes it, with the same tests", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		request := startedRevalidation(ctx, r, name)

		Expect(env.Client.Delete(ctx, request)).To(Succeed())
		pass(ctx, r, name)

		again := expectRevalidating(ctx, name, dcgmDiag)
		Expect(again.UID).NotTo(Equal(request.UID))

		setValidationPhase(ctx, again.Name, v1alpha1.ValidationPhaseSucceeded)
		pass(ctx, r, name)

		Expect(revalidatedOf(ctx, name)).To(beCondition(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			"in the ValidationRequest "+again.Name))
	})

	It("waits for the name of its ValidationRequest when another object holds it", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := drainedNode(ctx, rebootFailure)
		resolveAll(ctx, name)
		remediated(ctx, name)
		request := startedRevalidation(ctx, r, name)
		running := revalidatedOf(ctx, name)

		Expect(env.Client.Delete(ctx, request)).To(Succeed())
		Expect(env.Client.Create(ctx, &v1alpha1.ValidationRequest{
			ObjectMeta: metav1.ObjectMeta{Name: request.Name},
			Spec: v1alpha1.ValidationRequestSpec{Targets: []v1alpha1.ValidationTarget{{Name: name}},
				Tests: []string{dcgmDiag}, Trigger: v1alpha1.ValidationTriggerRevalidation},
		})).To(Succeed())

		// The format: the collision fails the pass, and the rate limiter retries it, in place of a 30 s requeue.
		_, err := reconcileOnce(ctx, r, name)
		Expect(kubeclient.IsCollision(err)).To(BeTrue(), "error: %v", err)
		Expect(revalidatedOf(ctx, name)).To(Equal(running))
		Expect(metav1.IsControlledBy(validationRequest(ctx, request.Name), getIncident(ctx, name))).To(BeFalse())
	})

	// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop_test.go: TestFullyDrainedInSession_Views_NeedASucceededWholeNodeDrain/a drain of an earlier session
	// BUG: next iteration: drain escalation and multiple faults. The drain of an earlier quarantine counts, so the
	// stage tests a node that nobody drained since its release. fullyDrainedInSession of fault-quarantine counts only a
	// drain of the current session. The root is in other stages: the quarantine stage quarantines the node again on
	// the same Incident, and the drain stage keeps the drain that ended. A fix: the drain stage drains again after the
	// last transition of Quarantined to True.
	PIt("does not count the drain of an earlier quarantine of the Incident", func(ctx SpecContext) {
		r := revalidating(ctx, dcgmDiag)
		name := uniqueName("node")
		createNode(ctx, name, nil)
		createIncident(ctx, name, rebootFailure(name)...)
		quarantine(ctx, name)
		recordDrain(ctx, name, time.Now().Add(-time.Hour), metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

		// The failure is resolved before the remediation, and the quarantine stage releases the node.
		resolveAll(ctx, name)
		skippedRemediation(ctx, name)
		pass(ctx, r, name)
		endQuarantine(ctx, name, v1alpha1.ReasonUnquarantined)

		// A new failure quarantines the node again, and the incident service resolves it with no drain since the
		// release.
		setEntries(ctx, name, rebootFailure(name)...)
		quarantine(ctx, name)
		recordRemediation(ctx, name, v1alpha1.ReasonSucceeded)
		resolveAll(ctx, name)
		remediated(ctx, name)
		pass(ctx, r, name)

		Expect(validationRequestsOf(ctx, name)).To(BeEmpty())
	})
})
