package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	extensionsv1beta1 "k8s.io/api/extensions/v1beta1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// withGangVolume gives the pod the gang volume that the preflight webhook adds to the pods of a gang.
func withGangVolume() podOption {
	return func(pod *corev1.Pod) {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: healthcache.GangConfigVolumeName,
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: "gang-config"},
				},
			},
		})
	}
}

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
		recordQuarantine(ctx, name, cordonSection.DeepCopy(), metav1.ConditionTrue, incidentv1alpha1.ReasonSucceeded)

		startManager(ctx, nil)

		Consistently(func(g Gomega) {
			g.Expect(drainSection(ctx, name)).To(BeNil())
			g.Expect(drainedOf(ctx, name)).To(Or(
				BeNil(),
				haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonFailed, "Cannot plan the drain: "),
			))
			g.Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		}).
			WithContext(ctx).
			WithTimeout(time.Second).
			Should(Succeed(), "the drainer must not decide with no Node")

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
	It("drains a quarantined node but not its DaemonSet pods, and records the end when the last pod goes, with no "+
		"other write of the Incident",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createPod(ctx, namespace, "gang-agent", node.Name, ownedBy("apps/v1", "DaemonSet"), withGangVolume())
			createPod(
				ctx,
				namespace,
				"agent",
				node.Name,
				ownedBy("apps/v1", "DaemonSet"),
				withLabels(map[string]string{extensionsv1beta1.DaemonSetTemplateGenerationKey: "1"}),
			)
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
				Should(Succeed(), "the watch of the pods queues the pass")
			Expect(evicted(ctx, namespace, "gang-agent")).To(BeFalse(), "the drain leaves a pod of a DaemonSet with no label")
			Expect(evicted(ctx, namespace, "agent")).To(BeFalse(), "the drain leaves a pod with the label of a DaemonSet")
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
				Should(Succeed(), "the watch of the DrainRequests queues the pass")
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
			seedDrain(ctx, node.Name, timeoutPlan(time.Minute), metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress)

			startAgedManager(ctx, nil, 55*time.Second)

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

	It("runs the pass of a refused eviction again after its error, and evicts the pod when the budget allows it",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeEntry(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, incidentv1alpha1.ReasonInProgress, ""))
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())
			Consistently(func() bool { return evicted(ctx, namespace, "app") }).
				WithContext(ctx).
				WithTimeout(time.Second).
				Should(BeFalse(), "the budget refuses the eviction")

			unblock()

			Eventually(func() bool { return evicted(ctx, namespace, "app") }).
				WithContext(ctx).
				WithTimeout(20*time.Second).
				Should(BeTrue(), "the rate limiter runs the failed pass again")
		})

	It("runs no pass for an update of a pod of the node that changes only a field that the cache drops",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			agent := createPod(ctx, namespace, "gang-agent", node.Name, ownedBy("apps/v1", "DaemonSet"), withGangVolume())
			createIncident(ctx, node.Name, nodeEntry(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(
					metav1.ConditionTrue,
					incidentv1alpha1.ReasonSucceeded,
					"Drained the node",
				))
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())

			before := settledPasses(ctx)

			current := &corev1.Pod{}
			Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(agent), current)).To(Succeed())
			current.Status.Message = "a message that the cache drops"
			Expect(env.Client.Status().Update(ctx, current)).To(Succeed())

			Consistently(func() (float64, error) { return testenv.Passes(Name) }).
				WithContext(ctx).
				WithTimeout(2 * time.Second).
				Should(Equal(before))
		},
	)
})

// settledPasses waits until the passes of the drainer stop for a second, and returns their number.
func settledPasses(ctx context.Context) float64 {
	GinkgoHelper()

	var settled float64

	Eventually(func(g Gomega) bool {
		first, err := testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		time.Sleep(time.Second)

		settled, err = testenv.Passes(Name)
		g.Expect(err).NotTo(HaveOccurred())

		return first == settled
	}).
		WithContext(ctx).
		WithTimeout(eventuallyTimeout).
		Should(BeTrue())

	return settled
}
