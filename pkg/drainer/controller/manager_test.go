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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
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
			seedDrain(
				ctx,
				node.Name,
				timeoutPlan(time.Minute),
				55*time.Second,
				metav1.ConditionFalse,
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

	It("runs the pass of a refused eviction again after a short wait, and evicts the pod when the budget allows it",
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
				Should(BeTrue(), "the requeue of the wait runs the pass again")
		})

	It("plans the drain when a label that a drain rule reads comes on the Node, and runs no pass for a change of "+
		"another field of the Node",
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

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())
			Expect(drainSection(ctx, node.Name)).To(BeNil(), "no drain rule matches the node")

			updateNode(ctx, node.Name, func(node *corev1.Node) {
				node.Spec.Taints = append(node.Spec.Taints, corev1.Taint{Key: "example.com/other", Effect: "NoSchedule"})
			})

			Consistently(func() (float64, error) { return testenv.Passes(Name) }).
				WithContext(ctx).
				WithTimeout(2*time.Second).
				Should(Equal(before), "a change of the taints of the node queues no pass")

			updateNode(ctx, node.Name, func(node *corev1.Node) {
				node.Labels["example.com/pool"] = "gpu"
			})

			Eventually(func(g Gomega) {
				g.Expect(drainSection(ctx, node.Name)).NotTo(BeNil())
				g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
			}).
				WithContext(ctx).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed(), "the label of the drain rule queues the pass")
		})

	It("runs no pass for a change of the Incident that the drain does not read, such as the condition of a later stage",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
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

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())
			incident := getIncident(ctx, node.Name)
			collected := incidentv1alpha1.StageCondition(
				incident,
				incidentv1alpha1.ConditionLogCollected,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
				"Collected by the spec",
			)
			_, err = stage.Record(ctx, env.Client, incident, "logcollector", &incidentv1alpha1.IncidentStatus{}, collected)
			Expect(err).NotTo(HaveOccurred())

			Consistently(func() (float64, error) { return testenv.Passes(Name) }).
				WithContext(ctx).
				WithTimeout(2 * time.Second).
				Should(Equal(before))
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

			before, err := testenv.SettledPasses(ctx, Name)
			Expect(err).NotTo(HaveOccurred())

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
