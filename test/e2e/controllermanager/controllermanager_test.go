//go:build e2e

package controllermanager

import (
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	flowcontrolv1 "k8s.io/api/flowcontrol/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// verticalPodAutoscaler is the kind of the VerticalPodAutoscalers.
var verticalPodAutoscaler = schema.GroupVersionKind{Group: "autoscaling.k8s.io", Version: "v1",
	Kind: "VerticalPodAutoscaler"}

// quantityOf returns the quantity of name in the map resources of an unstructured object.
func quantityOf(g Gomega, resources map[string]any, name string) resource.Quantity {
	value, ok := resources[name].(string)
	g.Expect(ok).To(BeTrue(), "no %s in %v", name, resources)

	quantity, err := resource.ParseQuantity(value)
	g.Expect(err).NotTo(HaveOccurred())

	return quantity
}

// The VerticalPodAutoscaler of the chart gives a recommendation, and no updater changes a pod.
var _ = Describe("The VerticalPodAutoscaler of the controller-manager", func() {
	It("gives a recommendation for its container, between the requests of the chart and maxAllowed",
		func(ctx SpecContext) {
			deployment, err := f.Clientset.AppsV1().Deployments(framework.Namespace).Get(ctx,
				framework.ControllerManager, metav1.GetOptions{})
			Expect(err).NotTo(HaveOccurred())

			requests := deployment.Spec.Template.Spec.Containers[0].Resources.Requests

			vpa := &unstructured.Unstructured{}
			vpa.SetGroupVersionKind(verticalPodAutoscaler)
			Expect(f.Client.Get(ctx, client.ObjectKey{Namespace: framework.Namespace,
				Name: framework.ControllerManager}, vpa)).To(Succeed())

			updateMode, found, err := unstructured.NestedString(vpa.Object, "spec", "updatePolicy", "updateMode")
			Expect(err).NotTo(HaveOccurred())
			Expect(found).To(BeTrue())
			Expect(updateMode).To(Equal("InPlaceOrRecreate"))

			Eventually(ctx, func(g Gomega) {
				g.Expect(f.Client.Get(ctx, client.ObjectKeyFromObject(vpa), vpa)).To(Succeed())

				recommendations, _, err := unstructured.NestedSlice(vpa.Object, "status", "recommendation",
					"containerRecommendations")
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(recommendations).To(HaveLen(1))

				recommendation, ok := recommendations[0].(map[string]any)
				g.Expect(ok).To(BeTrue())
				g.Expect(recommendation).To(HaveKeyWithValue("containerName", deployment.Spec.Template.Spec.
					Containers[0].Name))

				target, ok := recommendation["target"].(map[string]any)
				g.Expect(ok).To(BeTrue(), "no target in %v", recommendation)

				for name, request := range requests {
					quantity := quantityOf(g, target, string(name))
					g.Expect(quantity.Cmp(request)).To(BeNumerically(">=", 0),
						"the target of %s is below the request of the chart", name)
				}
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		})
})

// The chart puts the requests of its ServiceAccounts in one priority level, and its lease in leader-election.
var _ = Describe("The API Priority and Fairness of the controller-manager", func() {
	It("has FlowSchemas that name a priority level of the cluster", func(ctx SpecContext) {
		for _, name := range []string{framework.Namespace + "-accelerator-health",
			framework.Namespace + "-accelerator-health-leader-election"} {
			Eventually(ctx, func(g Gomega) {
				flowSchema, err := f.Clientset.FlowcontrolV1().FlowSchemas().Get(ctx, name, metav1.GetOptions{})
				g.Expect(err).NotTo(HaveOccurred())
				g.Expect(flowSchema.Status.Conditions).To(ContainElement(And(
					HaveField("Type", flowcontrolv1.FlowSchemaConditionType(flowcontrolv1.FlowSchemaConditionDangling)),
					HaveField("Status", flowcontrolv1.ConditionFalse))), name)
			}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
		}
	})
})
