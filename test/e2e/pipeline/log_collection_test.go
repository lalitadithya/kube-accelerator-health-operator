//go:build e2e

package pipeline

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	logcollectorcontroller "github.com/lalitadithya/kube-accelerator-health-operator/pkg/logcollector/controller"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// NVSentinel: tests/log_collector_test.go: TestLogCollectorFailure
var _ = Describe("A node failure with a rule that collects the logs of the node", Ordered, func() {
	var (
		nodeName string
		incident *incidentv1alpha1.Incident
		podName  string
	)

	BeforeAll(func(ctx SpecContext) {
		f.UsePolicies(ctx, logCollectionPolicies()...)

		nodeName = f.SelectNode(ctx, framework.KWOK)
	})

	It("collects the logs of the node after the drain, in a pod on the node that the Incident owns",
		func(ctx SpecContext) {
			f.Report(ctx, gpuFailure(nodeName, gpu0, reboot))
			f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionDrained,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)

			incident = getIncident(ctx, nodeName)
			podName = logcollectorcontroller.PodName(incident.UID, incidentv1alpha1.IncidentTypeNodeFailed, 1)

			var collector *corev1.Pod

			Eventually(ctx, func(g Gomega) {
				var err error

				collector, err = f.GetPod(ctx, framework.Namespace, podName)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(collector.Status.Phase).To(Equal(corev1.PodSucceeded))
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			Expect(collector.Spec.NodeName).To(Equal(nodeName))
			Expect(collector.Labels).To(HaveKeyWithValue(incidentv1alpha1.LogCollectorLabel, "true"))
			Expect(collector.Spec.ActiveDeadlineSeconds).To(HaveValue(BeEquivalentTo(300)))
			Expect(metav1.IsControlledBy(collector, incident)).To(BeTrue())

			condition := f.WaitForCondition(
				ctx,
				nodeName,
				incidentv1alpha1.ConditionLogCollected,
				metav1.ConditionTrue,
				incidentv1alpha1.ReasonSucceeded,
			)
			Expect(condition.Message).To(Equal("The pod " + podName + " of the log collection ended with the phase " +
				"Succeeded"))
		})

	// NVSentinel: tests/log_collector_test.go: TestLogCollectorFailure: Remediation succeeds despite log-collector failure
	It("requests the reboot of the node only after the log collection", func(ctx SpecContext) {
		remediationRequestName := framework.RemediationRequestName(nodeName, framework.NodeSelector(nodeName), reboot)
		remediationRequest := f.WaitForRemediationRequest(ctx, remediationRequestName)

		collected := f.Condition(ctx, nodeName, incidentv1alpha1.ConditionLogCollected)
		Expect(collected).NotTo(BeNil())
		Expect(remediationRequest.CreationTimestamp.Time).NotTo(BeTemporally("<", collected.LastTransitionTime.Time))
	})

	It("deletes the pod of the logs with the Incident", func(ctx SpecContext) {
		Expect(f.DeleteAndWait(ctx, incident)).To(Succeed())

		collector := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: framework.Namespace,
				Name:      podName,
			},
		}
		Expect(f.WaitForGone(ctx, collector)).To(Succeed())
	})
})
