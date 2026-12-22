//go:build e2e

package pipeline

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	logcollector "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/log_collector_test.go: TestLogCollectorFailure
var _ = Describe("A node failure with a rule that collects the logs of the node", Ordered, func() {
	var (
		node     string
		incident *v1alpha1.Incident
		pod      string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, logCollectionPolicies()...)

		node = f.SelectNode(ctx, framework.KWOK)
	})

	It("collects the logs of the node after the drain, in a pod on the node that the Incident owns",
		func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(node, gpu0, reboot))
			f.WaitForCondition(ctx, node, v1alpha1.ConditionDrained, metav1.ConditionTrue, v1alpha1.ReasonSucceeded)

			incident = getIncident(ctx, node)
			pod = logcollector.PodName(incident.UID, v1alpha1.IncidentTypeNodeFailed)

			var collector *corev1.Pod

			Eventually(ctx, func(g Gomega) {
				var err error
				collector, err = f.GetPod(ctx, framework.Namespace, pod)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(collector.Status.Phase).To(Equal(corev1.PodSucceeded))
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

			Expect(collector.Spec.NodeName).To(Equal(node))
			Expect(collector.Labels).To(HaveKeyWithValue(v1alpha1.LogCollectorLabel, "true"))
			Expect(collector.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
			Expect(metav1.IsControlledBy(collector, incident)).To(BeTrue())

			condition := f.WaitForCondition(ctx, node, v1alpha1.ConditionLogCollected, metav1.ConditionTrue,
				v1alpha1.ReasonSucceeded)
			Expect(condition.Message).To(Equal("The pod " + pod + " of the log collection ended with the phase " +
				"Succeeded"))
		})

	// NVSentinel: tests/log_collector_test.go: TestLogCollectorFailure: Remediation succeeds despite log-collector failure
	It("requests the reboot of the node only after the log collection", func(ctx SpecContext) {
		request := f.WaitForRemediationRequest(ctx, framework.RemediationRequestName(node,
			framework.NodeSelector(node), reboot))

		collected := f.Condition(ctx, node, v1alpha1.ConditionLogCollected)
		Expect(collected).NotTo(BeNil())
		Expect(request.CreationTimestamp.Time).NotTo(BeTemporally("<", collected.LastTransitionTime.Time))
	})

	It("deletes the pod of the logs with the Incident", func(ctx SpecContext) {
		Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())
		Expect(f.WaitForGone(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: framework.Namespace,
			Name: pod}})).To(Succeed())
	})
})
