package controller

import (
	"context"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
)

// trigger writes an annotation of the Incident to queue a pass of the drainer, as a write of another stage does.
func trigger(ctx context.Context, name string) {
	incident := getIncident(ctx, name)
	patch := client.MergeFrom(incident.DeepCopy())

	if incident.Annotations == nil {
		incident.Annotations = map[string]string{}
	}

	incident.Annotations["example.com/trigger"] = uniqueName("trigger")
	Expect(env.Client.Patch(ctx, incident, patch)).To(Succeed())
}

// triggerUntil queues passes of the Incident until check passes. A pass can read a pod cache that lags the last
// change of a pod, so one trigger is not always enough.
func triggerUntil(ctx context.Context, name string, check func(g Gomega)) {
	Eventually(func(g Gomega) {
		trigger(ctx, name)
		check(g)
	}).WithContext(ctx).WithPolling(500 * time.Millisecond).Should(Succeed())
}

var _ = Describe("The drainer in a manager", func() {
	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_RequeueMechanism
	It("decides and runs the drain of a quarantined node, and records its end", func(ctx SpecContext) {
		ruleSet := evictPolicy(ctx)
		node := createNode(ctx, nil)
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", node.Name)
		createIncident(ctx, node.Name, nodeFailure(node.Name))

		startManager(ctx, nil)
		quarantine(ctx, node)

		Eventually(func(g Gomega) {
			g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress,
				"Draining the node with the rule set "+ruleSet))
			g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		}).WithContext(ctx).Should(Succeed())

		endPod(ctx, namespace, "app")

		triggerUntil(ctx, node.Name, func(g Gomega) {
			g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
				"Drained the node with the rule set "+ruleSet))
		})
	})

	// NVSentinel: node-drainer/pkg/reconciler/nodestore_never_test.go: TestNodeStoreDrain_LiveNodeReadFails_NeverDecides/held faults to decide
	// A cache read cannot fail, so a Node that the cache does not have replaces the failed read of NVSentinel. The
	// Node watch queues the Incident when the Node comes.
	It("decides nothing until the Node of the Incident comes, and then drains it", func(ctx SpecContext) {
		evictPolicy(ctx)
		name := uniqueName("node")
		namespace := createNamespace(ctx)
		createPod(ctx, namespace, "app", name)
		createIncident(ctx, name, nodeFailure(name))
		recordQuarantine(ctx, name, &v1alpha1.QuarantineStatus{Cordoned: true}, metav1.ConditionTrue,
			v1alpha1.ReasonSucceeded)

		startManager(ctx, nil)

		Consistently(func(g Gomega) {
			g.Expect(drainSection(ctx, name)).To(BeNil())
			g.Expect(drainedOf(ctx, name)).To(BeNil())
			g.Expect(evicted(ctx, namespace, "app")).To(BeFalse())
		}).WithContext(ctx).WithTimeout(time.Second).Should(Succeed(), "the drainer must not decide with no Node")

		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name,
			Labels: map[string]string{corev1.LabelHostname: name}}}
		Expect(env.Client.Create(ctx, node)).To(Succeed())
		DeferCleanup(func(ctx context.Context) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
		})

		Eventually(func(g Gomega) {
			g.Expect(drainedOf(ctx, name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			g.Expect(evicted(ctx, namespace, "app")).To(BeTrue())
		}).WithContext(ctx).Should(Succeed(), "the drainer must decide and drain when the Node comes")
	})

	It("records the end of a drain when the last pod of the node goes, with no other write of the Incident",
		func(ctx SpecContext) {
			ruleSet := evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Eventually(func() bool { return evicted(ctx, namespace, "app") }).WithContext(ctx).Should(BeTrue())

			endPod(ctx, namespace, "app")

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded,
					"Drained the node with the rule set "+ruleSet))
			}).WithContext(ctx).WithTimeout(10*time.Second).Should(Succeed(), "the watch of the pods queues the pass")
		})

	It("deletes the pods of DeleteAfterTimeout at their timeout, with no change of a pod or of the Incident",
		func(ctx SpecContext) {
			// The shortest timeout of a pod policy is one minute, so the drain started 55 seconds ago.
			ruleSet := v1alpha1.RuleSetName(createPolicy(ctx, drainRule(timeoutPolicy(nil, time.Minute))), "drain")
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			createPod(ctx, namespace, "batch", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
			quarantine(ctx, node)
			seedDrain(ctx, node.Name, &v1alpha1.DrainStatus{RuleSet: ruleSet,
				StartTime: new(metav1.NewTime(time.Now().Add(-55 * time.Second)))},
				metav1.ConditionFalse, v1alpha1.ReasonInProgress)

			startManager(ctx, nil)

			Consistently(func() bool { return gone(ctx, namespace, "batch") }).WithContext(ctx).
				WithTimeout(time.Second).Should(BeFalse(), "the pod waits for its timeout")

			Eventually(func(g Gomega) {
				g.Expect(gone(ctx, namespace, "batch")).To(BeTrue())
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			}).WithContext(ctx).WithTimeout(20*time.Second).Should(Succeed(), "the requeue at the timeout deletes the pod")
		})

	It("runs the pass of a refused eviction again after its error, and evicts the pod when the budget allows it",
		func(ctx SpecContext) {
			evictPolicy(ctx)
			node := createNode(ctx, nil)
			namespace := createNamespace(ctx)
			pod := createPod(ctx, namespace, "app", node.Name, withLabels(map[string]string{"app": "app"}))
			runPod(ctx, pod)
			unblock := blockEvictions(ctx, namespace, "app", "app")
			createIncident(ctx, node.Name, nodeFailure(node.Name))

			startManager(ctx, nil)
			quarantine(ctx, node)

			Eventually(func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))
			}).WithContext(ctx).Should(Succeed())
			Consistently(func() bool { return evicted(ctx, namespace, "app") }).WithContext(ctx).
				WithTimeout(time.Second).Should(BeFalse(), "the budget refuses the eviction")

			unblock()

			Eventually(func() bool { return evicted(ctx, namespace, "app") }).WithContext(ctx).
				WithTimeout(20*time.Second).Should(BeTrue(), "the rate limiter runs the failed pass again")
		})

	// NVSentinel: node-drainer/pkg/reconciler/reconciler_integration_test.go: TestReconciler_MultipleNodesRequeue
	It("drains several nodes independently", func(ctx SpecContext) {
		evictPolicy(ctx)
		namespace := createNamespace(ctx)
		nodes := []*corev1.Node{createNode(ctx, nil), createNode(ctx, nil), createNode(ctx, nil)}

		for _, node := range nodes {
			createPod(ctx, namespace, node.Name+"-app", node.Name)
			createIncident(ctx, node.Name, nodeFailure(node.Name))
		}

		startManager(ctx, nil)

		for _, node := range nodes {
			quarantine(ctx, node)
		}

		for _, node := range nodes {
			Eventually(func() bool { return evicted(ctx, namespace, node.Name+"-app") }).WithContext(ctx).
				Should(BeTrue())
		}

		// The first node waits for its pod while the others end.
		for _, node := range nodes[1:] {
			endPod(ctx, namespace, node.Name+"-app")
			triggerUntil(ctx, node.Name, func(g Gomega) {
				g.Expect(drainedOf(ctx, node.Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
			})
		}

		Expect(drainedOf(ctx, nodes[0].Name)).To(haveDrained(metav1.ConditionFalse, v1alpha1.ReasonInProgress, ""))

		endPod(ctx, namespace, nodes[0].Name+"-app")
		triggerUntil(ctx, nodes[0].Name, func(g Gomega) {
			g.Expect(drainedOf(ctx, nodes[0].Name)).To(haveDrained(metav1.ConditionTrue, v1alpha1.ReasonSucceeded, ""))
		})
	})
})
