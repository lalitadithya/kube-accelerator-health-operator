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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// setCordon sets the cordon of the Node, as the quarantine stage or an operator does.
func setCordon(ctx context.Context, name string, cordoned bool) {
	node := &corev1.Node{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, node)).To(Succeed())
	node.Spec.Unschedulable = cordoned
	Expect(env.Client.Update(ctx, node)).To(Succeed())
}

// addReason appends an open copy of the first impact with the reason of the agent, as the incident service does.
func addReason(ctx context.Context, name, reason string) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		impact := *spec.Incidents[0].Impact[0].DeepCopy()
		impact.Reason, impact.Resolved = agent+"/"+reason, false
		spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, impact)
	})
}

// addFailure adds a failure to the Incident, as the incident service does for a failure of another type.
func addFailure(ctx context.Context, name string, failure v1alpha1.IncidentEntry) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		spec.Incidents = append(spec.Incidents, failure)
	})
}

// drainToSuccess runs the passes of a drain until it records Succeeded, and ends the evicted pods.
func drainToSuccess(ctx context.Context, r *Reconciler, node, namespace string, pods ...string) {
	startDrain(ctx, r, node)
	mustPass(ctx, r, node)

	for _, pod := range pods {
		Expect(evicted(ctx, namespace, pod)).To(BeTrue())
		endPod(ctx, namespace, pod)
	}

	mustPass(ctx, r, node)
	Expect(drainedOf(ctx, node)).To(HaveField("Status", metav1.ConditionTrue))
}

var _ = Describe("A drain that ended", func() {
	It("records Stopped for the generation of the resolution, with no plan and no new step", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		drainToSuccess(ctx, r, node.Name, namespace, "app")
		succeeded := drainedOf(ctx, node.Name)
		createPod(ctx, namespace, "late", node.Name)

		resolveAll(ctx, node.Name)
		quarantine(ctx, node)
		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"Nothing to drain"), HaveField("ObservedGeneration", incident.Generation)))
		Expect(succeeded.ObservedGeneration).To(BeNumerically("<", incident.Generation))
		Expect(incident.Status.Drain).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: incident.Generation}))
		Expect(evicted(ctx, namespace, "late")).To(BeFalse(), "a stopped drain moves no pod")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(incident.ResourceVersion))
	})
})

var _ = Describe("A drain that runs", func() {
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantinedEventCancelsOngoingDrain
	It("stops at the resolution of the failures, and moves no other pod", func(ctx SpecContext) {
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
		expectRefusedEviction(ctx, r, node.Name)

		resolveAll(ctx, node.Name)
		quarantine(ctx, node)
		unblock()

		for range 2 {
			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		}

		generation := getIncident(ctx, node.Name).Generation
		Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a stopped drain moves no other pod")
		Expect(drainSection(ctx, node.Name)).To(Equal(&v1alpha1.DrainStatus{ObservedGeneration: generation}))
		Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonStopped,
			"Nothing to drain"), HaveField("ObservedGeneration", generation)))
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_ReleaseOfARunningDrain_NeverDrainsTheReleasedNode
	It("stops with no write, keeps its section, and moves no other pod when the quarantine is released",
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
			expectRefusedEviction(ctx, r, node.Name)

			recorded, inProgress := drainSection(ctx, node.Name), drainedOf(ctx, node.Name)

			node.Spec.Unschedulable = false
			Expect(env.Client.Update(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			unblock()

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a stopped drain moves no other pod")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended))
			Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
			Expect(drainedOf(ctx, node.Name)).To(Equal(inProgress))
		})

	It("waits after a change of the spec until the condition Quarantined has the new generation",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			drainToSuccess(ctx, r, node.Name, namespace)
			addFailure(ctx, node.Name, nodeFailure(node.Name))

			waiting := getIncident(ctx, node.Name)
			Expect(stage.CaughtUp(waiting, v1alpha1.ConditionQuarantined)).To(BeFalse())

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(waiting.ResourceVersion), "the drainer waits")
			Expect(evicted(ctx, namespace, "gpu-1")).To(BeFalse())

			catchUp(ctx, node.Name)

			Expect(drainPlan(ctx, node.Name).Devices).To(HaveLen(1), "the drain was partial")
			Expect(startDrain(ctx, r, node.Name).Devices).To(BeEmpty(), "the failure of the node widens the drain")
			Expect(drainedOf(ctx, node.Name)).To(HaveField("ObservedGeneration", waiting.Generation))

			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, namespace, "gpu-1")).To(BeTrue())
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_CancelledEventWithOngoingDrain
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
	It("writes nothing and moves no pod in a drainer that starts after the end of the quarantine",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, evictPlan(v1alpha1.IncidentTypeNodeFailed), metav1.ConditionFalse,
				v1alpha1.ReasonInProgress)
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			restarted := newDrainer(ctx, nil)

			Expect(mustPass(ctx, restarted, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended), "the pass writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession
	It("that the end of its quarantine stopped is decided again when the quarantine holds the node again",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, evictPlan(v1alpha1.IncidentTypeNodeFailed), metav1.ConditionFalse,
				v1alpha1.ReasonInProgress)
			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			r := newDrainer(ctx, nil)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "the end of the quarantine stops the drain")

			addReason(ctx, node.Name, "XidError")
			quarantine(ctx, node)

			startDrain(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node"))
			Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEndsBeforeTheCancelCheck_NeverForceDeletes
	It("acts on the Incident of the pass when the quarantine ends after the read of the pass, and the next pass "+
		"stops", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "batch", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, timeoutPlan(time.Hour), metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)
		stale.CreationTimestamp = metav1.NewTime(stale.CreationTimestamp.Add(-61 * time.Minute))

		endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
		waitForCache(ctx, getIncident(ctx, node.Name))

		Expect(runPass(ctx, r, stale)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "batch")).To(BeTrue(), "the timeout of the pod is over")

		ended := getIncident(ctx, node.Name).ResourceVersion
		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended), "the pass writes nothing")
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
			expectRefusedEviction(ctx, r, node.Name)
			unblock()

			markDeleted(ctx, node.Name)
			recorded := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}), "no retry for a deleted Incident")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no eviction for a deleted Incident")

			endQuarantine(ctx, node.Name, v1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	It("acts on the Incident of the pass when someone deletes the Incident after the read of the "+
		"pass", func(ctx SpecContext) {
		createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Hour)))
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "batch", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		seedDrain(ctx, node.Name, timeoutPlan(time.Hour), metav1.ConditionFalse, v1alpha1.ReasonInProgress)
		r := newDrainer(ctx, nil)

		stale := getIncident(ctx, node.Name)
		stale.CreationTimestamp = metav1.NewTime(stale.CreationTimestamp.Add(-61 * time.Minute))

		markDeleted(ctx, node.Name)
		waitForCache(ctx, getIncident(ctx, node.Name))
		recorded := getIncident(ctx, node.Name).ResourceVersion

		Expect(runPass(ctx, r, stale)).To(Equal(waitResult))
		Expect(gone(ctx, namespace, "batch")).To(BeTrue(), "the timeout of the pod is over")

		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded), "a deleted Incident gets no record")
	})

	It("writes nothing and moves no pod while the response is paused, and goes on with its plan after the pause",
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

			planned := startDrain(ctx, r, node.Name)
			expectRefusedEviction(ctx, r, node.Name)

			setPaused(ctx, node.Name, true)
			catchUp(ctx, node.Name)
			unblock()

			paused := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(paused), "a paused pass writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a paused pass moves no pod")

			setPaused(ctx, node.Name, false)
			catchUp(ctx, node.Name)

			mustPass(ctx, r, node.Name)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the drain goes on after the pause")
			Expect(drainPlan(ctx, node.Name)).To(Equal(planned), "the pause does not change the plan")
			Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node"), HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation)))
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
			ended, plan := drainedOf(ctx, node.Name), drainPlan(ctx, node.Name)

			later(ctx, node.Name)
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainPlan(ctx, node.Name)).To(Equal(plan), "the later failure gives the same plan")
			Expect(drainedOf(ctx, node.Name)).To(And(HaveField("Reason", ended.Reason),
				HaveField("Message", ended.Message), HaveField("LastTransitionTime", ended.LastTransitionTime),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation)))

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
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
		Entry("a later failure of another GPU", func(ctx context.Context, node string) {
			updateSpec(ctx, node, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
			})
			catchUp(ctx, node)
		}, "gpu-1"),
		// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/no record and partial drain on does not cover a full drain
		Entry("a later failure of the node", func(ctx context.Context, node string) {
			addFailure(ctx, node, nodeFailure(node))
			catchUp(ctx, node)
		}, "cpu"),
	)

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEnds_DeletesCustomDrainsThenResets/new session drains a pod that started after the uncordon
	It("drains the node again when a later failure quarantines it after the release", func(ctx SpecContext) {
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
		addReason(ctx, node.Name, "XidError")
		quarantine(ctx, node)

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, r, node.Name)
			g.Expect(evicted(ctx, namespace, "later")).To(BeTrue())
		}).WithContext(ctx).WithTimeout(5*time.Second).Should(Succeed(), "the new quarantine must drain the node")
	})

	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_MatchDoesNotDrain/later event drains after the node stops matching
	It("that a stop rule set stopped is decided again for a later failure after the node stops matching",
		func(ctx SpecContext) {
			createPolicy(ctx, stopRule("stop", 10, nodeMatch(
				`"pool" in node.metadata.labels && node.metadata.labels["pool"] == "quarantine-only"`)),
				drainRule(v1alpha1.PodPolicy{Mode: v1alpha1.DrainModeEvict}))
			node := createNode(ctx, map[string]string{"pool": "quarantine-only"})
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			r := newDrainer(ctx, nil)

			mustPass(ctx, r, node.Name)
			Expect(drainedOf(ctx, node.Name)).To(BeNil())

			current := &corev1.Node{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(node), current)).To(Succeed())
			delete(current.Labels, "pool")
			Expect(env.Client.Update(ctx, current)).To(Succeed())

			addReason(ctx, node.Name, "XidError")
			catchUp(ctx, node.Name)

			Eventually(func(g Gomega) {
				_, _ = pass(ctx, r, node.Name)
				g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			}).WithContext(ctx).WithTimeout(5*time.Second).Should(Succeed(), "the later failure must drain the node")
		})
})
