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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	updateSpec(ctx, name, func(spec *incidentv1alpha1.IncidentSpec) {
		impact := *spec.Incidents[0].Impact[0].DeepCopy()
		impact.Reason, impact.Resolved = reason, false
		spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, impact)
	})
}

// addEntry adds an entry to the Incident, as the incident service does for an entry of another type.
func addEntry(ctx context.Context, name string, entry incidentv1alpha1.IncidentEntry) {
	updateSpec(ctx, name, func(spec *incidentv1alpha1.IncidentSpec) {
		spec.Incidents = append(spec.Incidents, entry)
	})
}

// drainToSuccess runs the passes of a drain until it records Succeeded, and ends the evicted pods.
func drainToSuccess(ctx context.Context, reconciler *drainer, nodeName, namespace string, pods ...string) {
	startDrain(ctx, reconciler, nodeName)
	mustPass(ctx, reconciler, nodeName)

	for _, pod := range pods {
		Expect(evicted(ctx, namespace, pod)).To(BeTrue())
		endPod(ctx, namespace, pod)
	}

	mustPass(ctx, reconciler, nodeName)
	Expect(drainedOf(ctx, nodeName)).To(HaveField("Status", metav1.ConditionTrue))
}

var _ = Describe("A drain that runs", func() {
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantinedEventCancelsOngoingDrain
	It("stops at the resolution of the impacts, and moves no other pod", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "app")
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, nil)

		startDrain(ctx, reconciler, node.Name)
		expectRefusedEviction(ctx, reconciler, node.Name)

		resolveAll(ctx, node.Name)
		quarantine(ctx, node)
		unblock()

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))

		incident := getIncident(ctx, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a stopped drain moves no other pod")
		Expect(incident.Status.Drain).To(Equal(&incidentv1alpha1.DrainStatus{ObservedGeneration: incident.Generation}))
		Expect(drainedOf(ctx, node.Name)).To(And(
			haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonStopped, "Nothing to drain"),
			HaveField("ObservedGeneration", incident.Generation),
		))

		Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
		Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(incident.ResourceVersion), "a later pass writes nothing")
		Expect(evicted(ctx, namespace, "app")).To(BeFalse())
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_ReleaseOfARunningDrain_NeverDrainsTheReleasedNode
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_HealthyNodes_NeverEvictOrWrite/Released session
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_StoredCancelledEventAfterRestart_DoesNotDrain
	It("stops with no write, keeps its section, and moves no other pod when the quarantine is released",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			expectRefusedEviction(ctx, reconciler, node.Name)

			recorded, inProgress := drainSection(ctx, node.Name), drainedOf(ctx, node.Name)

			node.Spec.Unschedulable = false
			Expect(env.Client.Update(ctx, node)).To(Succeed())
			endQuarantine(ctx, node.Name, incidentv1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			unblock()

			for range 2 {
				Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a stopped drain moves no other pod")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended))
			Expect(drainSection(ctx, node.Name)).To(Equal(recorded))
			Expect(drainedOf(ctx, node.Name)).To(Equal(inProgress))
		})

	It("goes on when someone uncordons the node", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		setCordon(ctx, node.Name, true)
		namespace := createNamespace(ctx)
		pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
		runPod(ctx, pod)
		unblock := blockEvictions(ctx, namespace, "app", "app")
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, nil)

		startDrain(ctx, reconciler, node.Name)
		expectRefusedEviction(ctx, reconciler, node.Name)

		setCordon(ctx, node.Name, false)

		expectRefusedEviction(ctx, reconciler, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))

		unblock()
		mustPass(ctx, reconciler, node.Name)
		Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		endPod(ctx, namespace, "app")
		mustPass(ctx, reconciler, node.Name)
		Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
	})

	It("moves no pod and stops its retries when someone deletes the Incident, and records nothing when the "+
		"quarantine ends",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			startDrain(ctx, reconciler, node.Name)
			expectRefusedEviction(ctx, reconciler, node.Name)
			unblock()

			markDeleted(ctx, node.Name)
			recorded := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}), "no retry for a deleted Incident")
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "no eviction for a deleted Incident")

			endQuarantine(ctx, node.Name, incidentv1alpha1.ReasonUnquarantined)
			ended := getIncident(ctx, node.Name).ResourceVersion

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(ended))
			Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))
			Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		})

	It("writes nothing and moves no pod while the response is paused, and goes on with its plan after the pause",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, nil)

			planned := startDrain(ctx, reconciler, node.Name)
			expectRefusedEviction(ctx, reconciler, node.Name)

			setPaused(ctx, node.Name, true)
			catchUp(ctx, node.Name)
			unblock()

			paused := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(paused), "a paused pass writes nothing")
			Expect(evicted(ctx, namespace, "app")).To(BeFalse(), "a paused pass moves no pod")

			setPaused(ctx, node.Name, false)
			catchUp(ctx, node.Name)

			mustPass(ctx, reconciler, node.Name)
			Expect(evicted(ctx, namespace, "app")).To(BeTrue(), "the drain goes on after the pause")
			Expect(drainPlan(ctx, node.Name)).To(Equal(planned), "the pause does not change the plan")
			Expect(drainedOf(ctx, node.Name)).To(And(
				haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, "Draining the node"),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation),
			))
		})
})

var _ = Describe("A drain that ended", func() {
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Full drain completed, returning already drained for current partial drain
	// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded full drain covers a later partial drain
	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Full drain completed, returning already drained for current full drain
	// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded full drain covers a later full drain
	It("of the whole node covers a later failure of a GPU: Drained takes the new generation with no new drain",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			reconciler := newDrainer(ctx, gpuKinds())

			drainToSuccess(ctx, reconciler, node.Name, namespace, "app")
			ended, plan := drainedOf(ctx, node.Name), drainPlan(ctx, node.Name)

			addEntry(ctx, node.Name, gpuEntry("GPU-0"))
			catchUp(ctx, node.Name)

			Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			Expect(drainPlan(ctx, node.Name)).To(Equal(plan), "the later entry gives the same plan")
			Expect(drainedOf(ctx, node.Name)).To(And(
				HaveField("Reason", ended.Reason),
				HaveField("Message", ended.Message),
				HaveField("LastTransitionTime", ended.LastTransitionTime),
				HaveField("ObservedGeneration", getIncident(ctx, node.Name).Generation),
			))

			recorded := getIncident(ctx, node.Name).ResourceVersion

			for range 2 {
				Expect(mustPass(ctx, reconciler, node.Name)).To(Equal(reconcile.Result{}))
			}

			Expect(getIncident(ctx, node.Name).ResourceVersion).To(Equal(recorded))
		})

	// NVSentinel: node-drainer/pkg/evaluator/evaluator_integration_test.go: TestEvaluator_IsNodeAlreadyDrained/Partial drain in completed for non-matching entity, returning not drained for current partial drain
	// NVSentinel: commons/pkg/drain/drain_test.go: TestIsNodeDrained_UsesRecordedScope/recorded partial does not cover a different entity
	It("of a GPU drains the pods of a later failure of another GPU, which it did not cover", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "gpu-0", node.Name, onGPU("GPU-0"))
		createPod(ctx, namespace, "gpu-1", node.Name, onGPU("GPU-1"))
		createPod(ctx, namespace, "cpu", node.Name)
		createIncident(ctx, node.Name, gpuEntry("GPU-0"))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, gpuKinds())

		drainToSuccess(ctx, reconciler, node.Name, namespace, "gpu-0")

		updateSpec(ctx, node.Name, func(spec *incidentv1alpha1.IncidentSpec) {
			spec.Incidents[0].Impact = append(spec.Incidents[0].Impact, gpuImpact("GPU-1"))
		})
		catchUp(ctx, node.Name)

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, reconciler, node.Name)
			g.Expect(evicted(ctx, namespace, "gpu-1")).To(BeTrue())
		}).
			WithContext(ctx).
			WithTimeout(5 * time.Second).
			Should(Succeed())
		Expect(evicted(ctx, namespace, "cpu")).To(BeFalse(), "the pod does not use a failed GPU")
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_SessionEnds_DeletesCustomDrainsThenResets/new session drains a pod that started after the uncordon
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_UnQuarantineCancellationDoesNotCancelFreshSession
	It("drains the node again when a later failure quarantines it after the release", func(ctx SpecContext) {
		evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "earlier", node.Name)
		createIncident(ctx, node.Name, nodeEntry(node.Name))
		quarantine(ctx, node)
		reconciler := newDrainer(ctx, nil)

		drainToSuccess(ctx, reconciler, node.Name, namespace, "earlier")

		resolveAll(ctx, node.Name)
		endQuarantine(ctx, node.Name, incidentv1alpha1.ReasonUnquarantined)
		mustPass(ctx, reconciler, node.Name)

		createPod(ctx, namespace, "later", node.Name)
		addReason(ctx, node.Name, "XidError")
		quarantine(ctx, node)

		Eventually(func(g Gomega) {
			_, _ = pass(ctx, reconciler, node.Name)
			g.Expect(evicted(ctx, namespace, "later")).To(BeTrue())
		}).
			WithContext(ctx).
			WithTimeout(5*time.Second).
			Should(Succeed(), "the new quarantine must drain the node")
	})
})
