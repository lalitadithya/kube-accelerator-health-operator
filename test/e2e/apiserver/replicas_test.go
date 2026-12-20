//go:build e2e

package apiserver

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// apiserverPodSelector selects the pods of the apiserver.
const apiserverPodSelector = "app.kubernetes.io/component=apiserver"

// runningAPIServerPods returns the running pods of the apiserver that no deletion stops.
func runningAPIServerPods(ctx context.Context, g Gomega) []corev1.Pod {
	list, err := f.Clientset.CoreV1().Pods(framework.Namespace).List(ctx,
		metav1.ListOptions{LabelSelector: apiserverPodSelector})
	g.Expect(err).NotTo(HaveOccurred())

	var pods []corev1.Pod

	for _, pod := range list.Items {
		if pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning {
			pods = append(pods, pod)
		}
	}

	return pods
}

// haveSpread matches a topology spread constraint of the chart with the topology key and the action.
func haveSpread(topologyKey string, action corev1.UnsatisfiableConstraintAction) OmegaMatcher {
	return And(HaveField("TopologyKey", topologyKey), HaveField("WhenUnsatisfiable", action),
		HaveField("MaxSkew", BeEquivalentTo(1)),
		HaveField("NodeAffinityPolicy", HaveValue(Equal(corev1.NodeInclusionPolicyHonor))),
		HaveField("NodeTaintsPolicy", HaveValue(Equal(corev1.NodeInclusionPolicyHonor))),
		HaveField("MatchLabelKeys", ConsistOf("pod-template-hash")))
}

// The HorizontalPodAutoscaler, the PodDisruptionBudget and the topology spread of the apiserver of the chart.
var _ = Describe("The replicas of the apiserver", func() {
	It("have a HorizontalPodAutoscaler with a CPU metric, a PodDisruptionBudget and a topology spread",
		func(ctx SpecContext) {
			Eventually(ctx, func(g Gomega) {
				hpa, err := f.Clientset.AutoscalingV2().HorizontalPodAutoscalers(framework.Namespace).Get(ctx,
					apiserverDeployment, getOptions)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(hpa.Status.Conditions).To(ContainElement(And(
					HaveField("Type", autoscalingv2.ScalingActive), HaveField("Status", corev1.ConditionTrue))))
				g.Expect(hpa.Status.CurrentMetrics).To(ContainElement(HaveField("Resource", And(Not(BeNil()),
					HaveField("Name", corev1.ResourceCPU), HaveField("Current.AverageUtilization", Not(BeNil()))))))
				g.Expect(hpa.Status.CurrentReplicas).To(BeNumerically(">=", 2))
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

			budget, err := f.Clientset.PolicyV1().PodDisruptionBudgets(framework.Namespace).Get(ctx,
				apiserverDeployment, getOptions)
			Expect(err).NotTo(HaveOccurred())
			Expect(budget.Spec.MaxUnavailable).To(HaveValue(Equal(intstr.FromInt32(1))))
			Expect(budget.Spec.UnhealthyPodEvictionPolicy).To(HaveValue(Equal(policyv1.AlwaysAllow)))

			selector, err := metav1.LabelSelectorAsSelector(budget.Spec.Selector)
			Expect(err).NotTo(HaveOccurred())

			Eventually(ctx, func(g Gomega) {
				current, err := f.Clientset.PolicyV1().PodDisruptionBudgets(framework.Namespace).Get(ctx,
					apiserverDeployment, getOptions)
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(current.Status.ExpectedPods).To(BeNumerically(">=", 2))

				pods := runningAPIServerPods(ctx, g)
				g.Expect(len(pods)).To(BeNumerically(">=", 2))

				for _, pod := range pods {
					g.Expect(selector.Matches(labels.Set(pod.Labels))).To(BeTrue(), "the pod %s", pod.Name)
					g.Expect(pod.Spec.TopologySpreadConstraints).To(ConsistOf(
						haveSpread("kubernetes.io/hostname", corev1.DoNotSchedule),
						haveSpread("topology.kubernetes.io/zone", corev1.ScheduleAnyway)), "the pod %s", pod.Name)
				}
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		})
})
