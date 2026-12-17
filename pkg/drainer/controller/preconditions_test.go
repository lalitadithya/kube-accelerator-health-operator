package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// reasonNodeDeleted is the reason of the condition Quarantined at the end of a quarantine for a deleted Node. The
// quarantine stage no longer ends a quarantine for a deleted Node, and the pending specs of that end keep the reason.
const reasonNodeDeleted = "NodeDeleted"

// setCordon sets the cordon of the Node, as the quarantine stage or an operator does.
func setCordon(ctx context.Context, name string, cordoned bool) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
	node.Spec.Unschedulable = cordoned
	Expect(env.Client.Update(ctx, node)).To(Succeed())
}

// addReason adds a reason to the first impact of the first failure of the Incident: a later failure of the same
// entity, as the router records it.
func addReason(ctx context.Context, name, reason string) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		spec.Incidents[0].Impact[0].Reasons = append(spec.Incidents[0].Impact[0].Reasons, reason)
	})
}

// addFailure adds a failure to the Incident, as the router does for a failure of another type.
func addFailure(ctx context.Context, name string, failure v1alpha1.IncidentEntry) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		spec.Incidents = append(spec.Incidents, failure)
	})
}

// drainToSuccess runs the passes of a drain until it ends: the decision, the record of InProgress, the evictions, the
// end of the pods, and the record of the end.
func drainToSuccess(ctx context.Context, r *Reconciler, node, namespace string, pods ...string) {
	startDrain(ctx, r, node)
	mustPass(ctx, r, node)

	for _, pod := range pods {
		Expect(evicted(ctx, namespace, pod)).To(BeTrue())
		endPod(ctx, namespace, pod)
	}

	mustPass(ctx, r, node)
	Expect(drainedOf(ctx, node)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
}

var _ = Describe("A drain that runs", func() {
	// node-drainer cancels the drain. Here the stage stops with no record: the pass writes nothing, and the drain
	// keeps its section and its condition InProgress.
	DescribeTable("stops with no record, keeps its section and its condition, and moves no other pod",
		func(ctx SpecContext, end func(ctx context.Context, node *corev1.Node)) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			startDrain(ctx, r, node.Name)
			// The format: the refused eviction fails the pass, and the rate limiter retries it, in place of a 30 s poll.
			expectRefusedEviction(ctx, r, node.Name)

			recorded, running := drainSection(ctx, node.Name), drainedOf(ctx, node.Name)

			end(ctx, node)
			stopped := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(stopped), "the pass writes nothing")
			Expect(drainedOf(ctx, node.Name)).To(Equal(running))
			Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
			Expect(recorded.RuleSet).To(Equal(ruleSet))

			unblock()

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a stopped drain moves no other pod")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(stopped))
		},
		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantinedEventCancelsOngoingDrain
		// The UnQuarantined event of NVSentinel comes when the faults of the node clear.
		Entry("when the failures of the node are resolved", func(ctx context.Context, node *corev1.Node) {
			resolveAll(ctx, node.Name)
		}),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_ReleaseOfARunningDrain_NeverDrainsTheReleasedNode
		// The Node watch queues only a new Node. The record of the release in the Incident queues the pass that
		// stops.
		Entry("when the quarantine is released", func(ctx context.Context, node *corev1.Node) {
			node.Spec.Unschedulable = false
			Expect(env.Client.Update(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
		}),
		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_AllowCompletionDeletedNode_CancelsAndEndsTheWait
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NodeMissingFromCache_CancelsOnlyADeletedNode/deleted
		// DROPPED: the quarantine no longer ends when its Node is deleted; the TTL controller will handle a deleted Node.
		// The quarantine stage records NodeDeleted after the deletion of the Node. The wait gauge of NVSentinel has
		// no counterpart.
		PEntry("when the Node of the quarantine is deleted", func(ctx context.Context, node *corev1.Node) {
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, reasonNodeDeleted)
		}),
	)

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_CancelledEventWithOngoingDrain
	// node-drainer cancels the drain of a cancelled quarantine. Here the quarantine stage cordons the node again, and
	// the condition Quarantined stays True, so the drain goes on.
	It("goes on when someone uncordons the node", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		setCordon(ctx, node.Name, true)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "app")
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		startDrain(ctx, r, node.Name)
		// The format: the refused eviction fails the pass, and the rate limiter retries it, in place of a 30 s poll.
		expectRefusedEviction(ctx, r, node.Name)

		setCordon(ctx, node.Name, false)

		expectRefusedEviction(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))

		unblock()
		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		endPod(ctx, namespace, "app")
		mustPass(ctx, r, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_StoredCancelledEventAfterRestart_DoesNotDrain
	// The quarantine ends only at its release, so the spec records the release in place of the cancel of NVSentinel.
	// The drain stops with no record, and keeps its condition InProgress.
	It("stops with no record and no eviction in a drainer that starts after the end of the quarantine",
		func(ctx SpecContext) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: new(metav1.Now())},
				metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			restarted := newDrainer(ctx, nil)

			Expect(mustPass(ctx, restarted, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended), "the pass writes nothing")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node"))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession
	// BUG: the removal of the Cancelled condition. The drain of an earlier quarantine keeps its section and the
	// condition InProgress. When the quarantine holds the node again, the stage goes on with the recorded decision and
	// its start time. The fix: decide again when the decision is older than the last change of Quarantined to True.
	PIt("that the end of its quarantine stopped is decided again when the quarantine holds the node again",
		func(ctx SpecContext) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			earlier := metav1.NewTime(time.Now().Add(-time.Hour))
			quarantine(ctx, node)
			// The drain of the earlier quarantine stopped with no record, so it keeps the condition InProgress.
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: &earlier},
				metav1.ConditionFalse, v1alpha1.ReasonInProgress)
			r := newDrainer(ctx, nil)

			before := time.Now().Add(-time.Second).Truncate(time.Second)
			Expect(startDrain(ctx, r, node.Name).StartTime.Time).To(BeTemporally(">=", before),
				"the new drain has a start of its own")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node"))

			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		})

	// A failure that opens again after the resolution gives exactly one new decision, and the passes after it keep that
	// decision. The drain then runs again.
	// BUG: the removal of the Cancelled condition. The resolution stops the drain with no record, so it keeps its
	// section and the condition InProgress. When the quarantine holds the node again for the new failure, the stage
	// goes on with the recorded decision and its start time. The fix: decide again when the decision is older than the
	// last change of Quarantined to True.
	PIt("that the resolution stopped is decided once again when a failure opens again, and then runs again",
		func(ctx SpecContext) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			startDrain(ctx, r, node.Name)
			expectRefusedEviction(ctx, r, node.Name)

			// The quarantine stage pauses the quarantine of the resolved Incident.
			resolveAll(ctx, node.Name)
			recordQuarantine(ctx, node.Name, getIncident(ctx, node.Name).Status.Quarantine, metav1.ConditionFalse,
				v1alpha1.ReasonPaused)

			recorded := getIncident(ctx, node.Name).ResourceVersion
			mustPass(ctx, r, node.Name)
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded),
				"a resolved Incident gets no new decision")
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))

			// The quarantine stage holds the node again for the failure that opens again.
			unblock()
			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents = []v1alpha1.IncidentEntry{nodeFailure(node.Name)}
			})
			quarantine(ctx, node)

			// The decision pass keeps the condition of the earlier drain.
			decision := startDrain(ctx, r, node.Name)
			Expect(decision.RuleSet).To(Equal(ruleSet))

			recorded = getIncident(ctx, node.Name).ResourceVersion
			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the new drain moves the pod")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded),
				"the step of the drain records no new decision")

			endPod(ctx, namespace, "app")

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			Expect(drainSection(ctx, node.Name)).To(Equal(decision), "the drain keeps its decision and its start")
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEndsBeforeTheCancelCheck_NeverForceDeletes
	// The pass reads the Incident before the release. The next pass stops the drain with no record.
	It("acts on the Incident of the pass when the quarantine ends after the read of the pass, and the next pass stops", func(ctx SpecContext) {
		ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour))), "drain")
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "batch", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
			StartTime: new(metav1.NewTime(time.Now().Add(-61 * time.Minute)))},
			metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)

		endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
		waitForCache(ctx, getIncident(ctx, node.Name))

		// The format: only step 1 checks the session, so the pass deletes the pod with the Incident that it read.
		Expect(runPass(ctx, r, stale)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "batch")).To(BeTrue(), "the timeout of the pod is over")
		ended := getIncident(ctx, node.Name).ResourceVersion

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended), "the pass writes nothing")
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
	})

	It("moves no pod and stops its retries when someone deletes the Incident, and records nothing when the quarantine ends",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			startDrain(ctx, r, node.Name)
			// The format: the refused eviction fails the pass, and the rate limiter retries it, in place of a 30 s poll.
			expectRefusedEviction(ctx, r, node.Name)
			unblock()

			markDeleted(ctx, node.Name)
			recorded := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}), "no retry for a deleted Incident")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no eviction for a deleted Incident")

			// The quarantine stage lifts the quarantine of the deleted Incident. The drain stops with no record.
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	It("acts on the Incident of the pass when someone deletes the Incident after the read of the pass", func(ctx SpecContext) {
		ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour))), "drain")
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "batch", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
			StartTime: new(metav1.NewTime(time.Now().Add(-61 * time.Minute)))},
			metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)

		markDeleted(ctx, node.Name)
		waitForCache(ctx, getIncident(ctx, node.Name))
		recorded := getIncident(ctx, node.Name).ResourceVersion

		// The format: only step 1 checks the deletion, so the pass deletes the pod with the Incident that it read.
		Expect(runPass(ctx, r, stale)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "batch")).To(BeTrue(), "the timeout of the pod is over")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a deleted Incident gets no record")
	})
})

var _ = Describe("A drain that ended", func() {
	DescribeTable("covers a later failure of the quarantine that it moved the pods of",
		func(ctx SpecContext, partial bool, later func(ctx context.Context, node string)) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			failure := nodeFailure(node.Name)

			if partial {
				createPod(ctx, namespace, "app", node.Name, onGPU("GPU-0"))
				failure = gpuFailure("GPU-0")
			} else {
				createPod(ctx, namespace, "app", node.Name)
			}

			createIncident(ctx, node.Name, failure)
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			drainToSuccess(ctx, r, node.Name, namespace, "app")

			createPod(ctx, namespace, "late", node.Name, onGPU("GPU-0"))
			later(ctx, node.Name)

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(evicted(ctx, namespace, "late")).To(BeFalse())
		},
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Full drain completed, returning already drained for current full drain
		// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded full drain covers a later full drain
		Entry("a drain of the whole node covers a later failure of the node", false,
			func(ctx context.Context, node string) { addReason(ctx, node, "XidError") }),
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Full drain completed, returning already drained for current partial drain
		// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded full drain covers a later partial drain
		Entry("a drain of the whole node covers a later failure of a GPU", false,
			func(ctx context.Context, node string) { addFailure(ctx, node, gpuFailure("GPU-0")) }),
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Partial drain in completed for matching entity, returning already drained for current partial drain
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_loop_test.go: TestJoinTarget_Records_PreferTheScopeThenTheWholeNode/a Succeeded record of the scope with no open fault
		Entry("a drain of a GPU covers a later failure of the GPU", true,
			func(ctx context.Context, node string) { addReason(ctx, node, "XidError") }),
	)

	// BUG: checkPreconditions never decides a Succeeded drain again. After a partial drain ends, a failure of another
	// GPU or of the node moves no pod. The drain does not cover the failure (evaluator.InsideDrain), so the remediation
	// stage never remediates it. NVSentinel drains such a fault. The fix: the pass decides again when the open failures
	// need more than the Succeeded drain, as widenedDrain does.
	DescribeTable("of a GPU drains the pods of a later failure that it did not cover",
		func(ctx SpecContext, later func(ctx context.Context, node string), pod string) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createPod(ctx, namespace, "cpu", node.Name)
			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			drainToSuccess(ctx, r, node.Name, namespace, "gpu-0")

			later(ctx, node.Name)

			Eventually(func(g Gomega) {
				_, _ = pass(ctx, r, node.Name)
				g.Expect(evicted(ctx, namespace, pod)).To(BeTrue())
			}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Succeed())
		},
		// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Partial drain in completed for non-matching entity, returning not drained for current partial drain
		// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded partial does not cover a different entity
		PEntry("a later failure of another GPU", func(ctx context.Context, node string) {
			updateSpec(ctx, node, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
		}, "gpu-1"),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/no record and partial drain on does not cover a full drain
		PEntry("a later failure of the node", func(ctx context.Context, node string) {
			addFailure(ctx, node, nodeFailure(node))
		}, "cpu"),
	)

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEnds_DeletesCustomDrainsThenResets/new session drains a pod that started after the uncordon
	// BUG: a new failure after the release quarantines the same Incident again, but checkPreconditions stops at the
	// Drained condition Succeeded of the earlier quarantine. So the pods that started on the node after the uncordon
	// stay. NVSentinel drains the node again in a new session (ADR-067). The fix: the pass decides again when the
	// condition Drained is older than the last transition of the condition Quarantined to True.
	PIt("drains the node again when a later failure quarantines it after the release", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "earlier", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		drainToSuccess(ctx, r, node.Name, namespace, "earlier")

		resolveAll(ctx, node.Name)
		endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
		mustPass(ctx, r, node.Name)

		createPod(ctx, namespace, "later", node.Name)
		updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
			spec.Incidents = []v1alpha1.IncidentEntry{nodeFailure(node.Name)}
		})
		time.Sleep(time.Second) // the new quarantine starts in a later second than the end of the earlier drain
		quarantine(ctx, node)

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, r, node.Name)
			g.Expect(evicted(ctx, namespace, "later")).To(BeTrue())
		}).WithContext(ctx).WithTimeout(5*time.Second).Should(Succeed(), "the new quarantine must drain the node")
	})

	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_MatchDoesNotDrain/later event drains after the node stops matching
	// BUG: checkPreconditions never decides a Stopped drain again, also after the node no longer matches the stop rule
	// set.
	// NVSentinel evaluates the stop rule sets for each fault, so a later fault drains the node. The fix: decide a
	// Stopped drain again when the failures of the Incident change, as decideAgain of the remediation stage does.
	PIt("that a stop rule set stopped is decided again for a later failure after the node stops matching",
		func(ctx SpecContext) {
			createPolicy(ctx, v1alpha1.DrainRule{Name: "stop", Priority: 10, Match: nodeMatch(
				`"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`)},
				drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, map[string]string{"pool": "quarantine-only"})
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			decideOnce(ctx, r, node.Name)
			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped, ""))

			current := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())
			delete(current.Labels, "pool")
			Expect(env.Client.Update(ctx, current)).To(Succeed())

			addReason(ctx, node.Name, "XidError")

			Eventually(func(g Gomega) {
				_, _ = pass(ctx, r, node.Name)
				g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			}).WithContext(ctx).WithTimeout(5*time.Second).Should(Succeed(), "the later failure must drain the node")
		})
})
