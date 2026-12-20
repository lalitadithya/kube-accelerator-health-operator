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

// addReason adds a reason to the first impact of the first failure, as for a later failure of the same device.
func addReason(ctx context.Context, name, reason string) {
	updateSpec(ctx, name, func(spec *v1alpha1.IncidentSpec) {
		spec.Incidents[0].Impact[0].Reasons = append(spec.Incidents[0].Impact[0].Reasons, reason)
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
	It("records Succeeded again for the generation of the resolution, with no new step", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))
		quarantine(ctx, node)
		r := newDrainer(ctx, nil)

		drainToSuccess(ctx, r, node.Name, namespace, "app")
		succeeded, recorded := drainedOf(ctx, node.Name), drainSection(ctx, node.Name)

		resolveAll(ctx, node.Name)
		endQuarantine(ctx, node.Name, v1alpha1.ReasonPaused)
		Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
			succeeded.Message), HaveField("ObservedGeneration", incident.Generation)))
		Expect(succeeded.ObservedGeneration).To(BeNumerically("<", incident.Generation))
		Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
	})
})

var _ = Describe("A drain that runs", func() {
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantinedEventCancelsOngoingDrain
	It("goes on after the resolution of the failures", func(ctx SpecContext) {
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

		recorded := drainSection(ctx, node.Name)

		resolveAll(ctx, node.Name)
		endQuarantine(ctx, node.Name, v1alpha1.ReasonPaused)
		unblock()

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, r, node.Name)
			g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Succeed())
		Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
		Expect(recorded.RuleSet).To(Equal(ruleSet))
		Expect(drainedOf(ctx, node.Name)).To(HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation))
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

			Expect(drainSection(ctx, node.Name).Devices).To(HaveLen(1), "the drain was partial")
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
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended), "the pass writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession
	PIt("that the end of its quarantine stopped is decided again when the quarantine holds the node again",
		func(ctx SpecContext) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			earlier := metav1.NewTime(time.Now().Add(-time.Hour))
			quarantine(ctx, node)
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

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEndsBeforeTheCancelCheck_NeverForceDeletes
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
			ended := drainedOf(ctx, node.Name)

			createPod(ctx, namespace, "late", node.Name, onGPU("GPU-0"))
			later(ctx, node.Name)
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, r, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainedOf(ctx, node.Name)).To(And(HaveField("Reason", ended.Reason),
				HaveField("Message", ended.Message), HaveField("LastTransitionTime", ended.LastTransitionTime),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation)))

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

	It("of a GPU grows to the whole node when the failures needed it, and were resolved before the drain grew",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
			createPod(ctx, namespace, "cpu", node.Name)
			createIncident(ctx, node.Name, gpuFailure("GPU-0"))
			quarantine(ctx, node)
			r := newDrainer(ctx, gpuKinds())

			drainToSuccess(ctx, r, node.Name, namespace, "gpu-0")

			updateSpec(ctx, node.Name, func(spec *v1alpha1.IncidentSpec) {
				spec.Incidents = append(spec.Incidents, v1alpha1.IncidentEntry{Type: v1alpha1.IncidentTypeNodeFailed,
					Status: metav1.ConditionFalse})
				spec.Incidents[0].Status, spec.Incidents[0].Impact = metav1.ConditionFalse, nil
			})
			endQuarantine(ctx, node.Name, v1alpha1.ReasonPaused)
			mustPass(ctx, r, node.Name)

			Expect(drainSection(ctx, node.Name).Devices).To(BeEmpty(), "a drain of the whole node")
			Expect(drainedOf(ctx, node.Name)).To(And(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node with the rule"), HaveField("ObservedGeneration",
				getIncident(ctx, node.Name).Generation)))

			Eventually(func(g Gomega) {
				_, _ = pass(ctx, r, node.Name)
				g.Expect(evicted(ctx, namespace, "cpu")).To(BeTrue())
			}).WithContext(ctx).WithTimeout(5 * time.Second).Should(Succeed())
		})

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
		time.Sleep(time.Second)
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
