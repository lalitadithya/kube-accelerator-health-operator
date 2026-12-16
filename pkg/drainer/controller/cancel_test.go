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

// drainToSuccess runs the passes of a drain of the node until it ends: the decision, the eviction of the pods, the
// end of the pods by the kubelet, and the record of the end.
func drainToSuccess(ctx context.Context, r *Reconciler, node, namespace string, pods ...string) {
	mustPass(ctx, r, node)
	mustPass(ctx, r, node)

	for _, pod := range pods {
		Expect(evicted(ctx, namespace, pod)).To(BeTrue())
		endPod(ctx, namespace, pod)
	}

	mustPass(ctx, r, node)
	Expect(drainedOf(ctx, node)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
}

var _ = Describe("A drain that runs", func() {
	DescribeTable("is cancelled, keeps its section, and moves no other pod",
		func(ctx SpecContext, end func(ctx context.Context, node *corev1.Node), why string) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			mustPass(ctx, r, node.Name)
			Expect(mustPass(ctx, r, node.Name)).To(Equal(pollResult))

			recorded := drainSection(ctx, node.Name)

			end(ctx, node)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
				"The drain is cancelled: "+why))
			Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
			Expect(recorded.RuleSet).To(Equal(ruleSet))

			unblock()

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a cancelled drain moves no other pod")
		},
		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantinedEventCancelsOngoingDrain
		// The UnQuarantined event of NVSentinel comes when the faults of the node are resolved.
		Entry("when the failures of the node are resolved", func(ctx context.Context, node *corev1.Node) {
			resolveAll(ctx, node.Name)
		}, "the failures of the node are resolved"),
		// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_ReleaseOfARunningDrain_NeverDrainsTheReleasedNode
		// The update of the Node at the release queues no pass of the drainer: the Node watch queues only a new
		// Node. The record of the release in the Incident queues the pass that cancels.
		Entry("when the quarantine is released", func(ctx context.Context, node *corev1.Node) {
			node.Spec.Unschedulable = false
			Expect(env.Client.Update(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
		}, "the quarantine of the node ended"),
		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_CancelledEventWithOngoingDrain
		Entry("when someone else ends the quarantine", func(ctx context.Context, node *corev1.Node) {
			endQuarantine(ctx, node.Name, v1alpha1.ReasonCancelled)
		}, "someone else ended the quarantine of the node"),
		// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_AllowCompletionDeletedNode_CancelsAndEndsTheWait
		// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NodeMissingFromCache_CancelsOnlyADeletedNode/deleted
		// The quarantine stage records NodeDeleted after the deletion of the Node. The gauge of the wait of
		// NVSentinel has no counterpart.
		Entry("when the Node of the quarantine is deleted", func(ctx context.Context, node *corev1.Node) {
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, v1alpha1.ReasonNodeDeleted)
		}, "the Node of the quarantine was deleted"),
	)

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_StoredCancelledEventAfterRestart_DoesNotDrain
	It("is cancelled with no eviction by a drainer that starts after the end of the quarantine", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: new(metav1.Now())},
			metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		endQuarantine(ctx, node.Name, v1alpha1.ReasonCancelled)

		restarted := newDrainer(ctx, nil)

		Expect(mustPass(ctx, restarted, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonCancelled,
			"someone else ended the quarantine of the node"))
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession
	It("that was cancelled is decided again when the quarantine holds the node again", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		earlier := metav1.NewTime(time.Now().Add(-time.Hour))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet, StartTime: &earlier},
			metav1.ConditionFalse, v1alpha1.ReasonCancelled)
		r := newDrainer(ctx, nil)

		before := time.Now().Add(-time.Second).Truncate(time.Second)
		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
			"Draining the node"))
		Expect(drainSection(ctx, node.Name).StartTime.Time).To(BeTemporally(">=", before),
			"the new drain has a start of its own")

		mustPass(ctx, r, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEndsBeforeTheCancelCheck_NeverForceDeletes
	// The pass reads the Incident before the release, and the cancel check of the timeout eviction reads it again
	// from the store after the release.
	It("does not force-delete a pod when the quarantine ends after the read of the pass", func(ctx SpecContext) {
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

		Expect(r.drainNode(ctx, stale)).To(Equal(pollResult))
		Expect(evicted(ctx, namespace, "batch")).To(BeFalse(), "the drainer must not force-delete after the release")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonCancelled, ""))
		Expect(evicted(ctx, namespace, "batch")).To(BeFalse())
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

	// BUG: drainNode ends a drain for good: a drain that Succeeded is never decided again for the same Incident. A
	// partial drain moves only the pods of its devices, so the pods of a GPU that fails after the end of a partial
	// drain, or of the whole node for a failure of the node, are never moved, and the remediation stage, which needs
	// the drain to cover the failure (evaluator.InsideDrain), never remediates it. NVSentinel drains such a fault
	// (TestJoinTarget: a whole-node fault never joins a scoped record; IsNodeDrained: a recorded partial drain does
	// not cover another entity). The fix: drainNode decides again when the open failures need more than a drain that
	// Succeeded moved, as widenedDrain does for a drain that runs.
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
	// BUG: after the release of the quarantine, a new failure quarantines the same Incident again (quarantine.go: "A
	// failure after the release starts the quarantine again, on an Incident that keeps the drain"), but drainNode
	// ends at the Drained condition Succeeded of the earlier quarantine: it never drains the node again, and the pods
	// that started on the node after the uncordon stay. NVSentinel drains the node again in a new session (ADR-067
	// safety rule "Records from an earlier quarantine session"). The fix: a drain that ended before the quarantine
	// started again is decided again, for example when the condition Drained is older than the last transition of
	// the condition Quarantined to True.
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
	// BUG: drainNode ends a drain for good when it is Stopped, so a later failure of the node is never decided again,
	// also after the node stopped matching the stop rule set. NVSentinel evaluates the stop rule sets for each fault,
	// so a later fault drains the node once it no longer matches. The remediation stage decides again a remediation
	// that no rule set stopped when the failures change (decideAgain), but the drainer has no counterpart. The fix:
	// decide a Stopped drain again when the failures of the Incident change, as decideAgain of the remediation stage
	// does with the observed generation of the condition.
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
