package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

var _ = Describe("The drainer in a manager", func() {
	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_LiveNodeReadFails_NeverDecides/held faults to decide
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/missing node waits and is not a rule error
	// NVSentinel: node-drainer/pkg/evaluator/custom_drain_test.go: TestEvaluateEventWithDatabase_NodeMissingFromCache_RetriesInsteadOfGuessing
	// NVSentinel: tests/cold_start_test.go: TestNodeDrainerColdStart
	// NVSentinel: tests/cold_start_test.go: TestNodeDrainerColdStart: ND processes missed event via cold-start query
	It("decides nothing until the Node of the Incident comes, and then drains it", func(ctx SpecContext) {
		evictPolicy(ctx)

		name := uniqueName("node")
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", name)
		createIncident(ctx, name, nodeEntry(name))
		recordQuarantine(ctx, name, cordonStatus.DeepCopy(), incidentv1alpha1.ReasonSucceeded)

		startManager(ctx, nil)

		Consistently(func(g Gomega) {
			g.Expect(drainStatus(ctx, name)).To(BeNil())
			g.Expect(drainedOf(ctx, name)).To(Or(
				BeNil(),
				haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, "Cannot plan the drain: "),
			))
			g.Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		}).
			WithContext(ctx).
			WithTimeout(time.Second).
			Should(Succeed(), "the drainer must not decide with no Node")
		Eventually(func() ([]string, error) {
			return env.EventReasons(ctx, metav1.NamespaceDefault, name, corev1.EventTypeWarning)
		}).Should(ContainElement(eventReason), "the Warning Event of the failed reconcile")

		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{
				Name:   name,
				Labels: map[string]string{corev1.LabelHostname: name},
			},
		}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
		})

		Eventually(func(g Gomega) {
			g.Expect(drainedOf(ctx, name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))
			g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		}).
			WithContext(ctx).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(Succeed(), "the drainer must decide and drain when the Node comes")
	})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_RequeueMechanism
	// NVSentinel: node-drainer/pkg/informers/informers_test.go: TestInformerTransformsIntegrateWithIndexes
	It("drains a quarantined node, and records the end when the last pod goes, with no other write of the Incident",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					"Draining the node",
				))
				g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())

			endPod(ctx, namespace, "app")

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"Drained the node",
				))
			}).
				WithContext(ctx).
				WithTimeout(10*time.Second).
				Should(Succeed(), "the watch of the pods queues the reconcile")
		})

	// NVSentinel: tests/node_drainer_custom_drain_test.go: TestNodeDrainerCustomDrain: custom drain completes when the DrainRequest is marked done
	It("records the end of a drain when the drain plugin completes its DrainRequest, with no other change",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(externalPolicy()))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "slurm-worker", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)

			startManager(ctx, nil)

			var drainRequest *incidentv1alpha1.DrainRequest

			Eventually(func(g Gomega) {
				drainRequests := drainRequestsOf(ctx, node.Name)
				g.Expect(drainRequests).To(HaveLen(1))

				drainRequest = &drainRequests[0]
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionFalse,
					incidentv1alpha1.ReasonInProgress,
					waitingFor(drainRequest),
				))
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())

			setDrainComplete(ctx, drainRequest, metav1.ConditionTrue)

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"Drained the node",
				))
			}).
				WithContext(ctx).
				WithTimeout(10*time.Second).
				Should(Succeed(), "the watch of the DrainRequests queues the reconcile")
			Expect(evicted(ctx, namespace, "slurm-worker")).To(BeFalse())
		})

	It("deletes the pods of DeleteAfterTimeout at their timeout, with no change of a pod or of the Incident",
		func(ctx SpecContext) {
			createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Minute)))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "batch", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))
			quarantine(ctx, node)
			seedDrain(
				ctx,
				node.Name,
				timeoutPlan(time.Minute),
				55*time.Second,
				incidentv1alpha1.ReasonInProgress,
			)

			startManager(ctx, nil)

			Consistently(func() bool { return gone(ctx, namespace, "batch") }).
				WithContext(ctx).
				WithTimeout(time.Second).
				Should(BeFalse(), "the pod waits for its timeout")

			Eventually(func(g Gomega) {
				g.Expect(gone(ctx, namespace, "batch")).To(BeTrue())
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded, ""))
			}).
				WithContext(ctx).
				WithTimeout(20*time.Second).
				Should(Succeed(), "the requeue at the timeout deletes the pod")
		})

	// NVSentinel: node-drainer/pkg/reconciler/stop_integration_test.go: TestReconciler_StopRule_MatchDoesNotDrain/later event drains after the node stops matching
	// NVSentinel: node-drainer/pkg/evaluator/stop_test.go: TestEvaluateEventWithDatabase_StopRule/no match continues to the drain
	// NVSentinel: commons/pkg/ruleset/evaluate_test.go: TestEvaluate_Winner/MissedRuleSet_NextOneWins
	It("plans the drain when a label that a drain rule reads comes on the Node",
		func(ctx SpecContext) {
			gpuPool := `"example.com/pool" in node.metadata.labels && node.metadata.labels["example.com/pool"] == "gpu"`
			createPolicy(ctx, namedDrainRule(
				"gpu-pool",
				nodeMatch(gpuPool),
				incidentv1alpha1.PodPolicy{Mode: incidentv1alpha1.DrainModeEvict},
			))
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeEntry(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Consistently(func() *incidentv1alpha1.DrainStatus { return drainStatus(ctx, node.Name) }).
				WithContext(ctx).
				WithTimeout(time.Second).
				Should(BeNil(), "no drain rule matches the node")

			updateNode(ctx, node.Name, func(node *corev1.Node) {
				node.Labels["example.com/pool"] = "gpu"
			})

			Eventually(func(g Gomega) {
				g.Expect(drainStatus(ctx, node.Name)).NotTo(BeNil())
				g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed(), "the label of the drain rule queues the reconcile")
		})
})
