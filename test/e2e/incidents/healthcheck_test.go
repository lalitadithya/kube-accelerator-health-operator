//go:build e2e

package incidents

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The health check client of the README: a DaemonSet that reports the incident in an annotation of its node.
const (
	// healthCheckAnnotation is the node annotation whose incident the client reports.
	healthCheckAnnotation = "health-check-client/incident"
	// healthCheckSelector selects the pods of the DaemonSet of the client.
	healthCheckSelector = "app.kubernetes.io/name=health-check-client"
	// healthCheckAgent is the agent of the reports of the client: namespace/name of the service account of its pod.
	healthCheckAgent = framework.Namespace + "/health-check-client"
)

// annotateNode sets the annotation of the health check client on the node, or removes it for an empty value.
func annotateNode(ctx context.Context, node, value string) {
	GinkgoHelper()

	Expect(f.UpdateNode(ctx, node, func(n *corev1.Node) {
		if value == "" {
			delete(n.Annotations, healthCheckAnnotation)

			return
		}

		if n.Annotations == nil {
			n.Annotations = map[string]string{}
		}

		n.Annotations[healthCheckAnnotation] = value
	})).To(Succeed())
}

// waitForHealthCheckPod waits until a pod of the health check client runs on the node.
func waitForHealthCheckPod(ctx context.Context, node string) {
	GinkgoHelper()

	Eventually(ctx, func(g Gomega) {
		pods, err := f.Clientset.CoreV1().Pods(framework.Namespace).List(ctx, metav1.ListOptions{
			LabelSelector: healthCheckSelector, FieldSelector: "spec.nodeName=" + node})
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pods.Items).To(ContainElement(HaveField("Status.Phase", corev1.PodRunning)),
			"no running pod of the health check client on the node %s: start the environment with Tilt", node)
	}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())
}

// healthCheckImpact returns the impact of the reason of the health check client in the Incident of the node, or nil.
func healthCheckImpact(ctx context.Context, node, reason string) (*v1alpha1.Impact, error) {
	incident, err := f.GetIncident(ctx, node)
	if err != nil {
		return nil, fmt.Errorf("failed to find the impact of the health check client: %w", err)
	}

	for _, entry := range incident.Spec.Incidents {
		for i := range entry.Impact {
			if entry.Impact[i].Agent == healthCheckAgent && entry.Impact[i].Reason == reason {
				return &entry.Impact[i], nil
			}
		}
	}

	return nil, nil
}

// The health check client sends the token of its pod, which the apiserver accepts only for the node of the pod.
var _ = Describe("The health check client", func() {
	It("reports the incident in the annotation of its node with the token of its pod, and the annotation of the end "+
		"resolves the failure", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.Real)
		waitForHealthCheckPod(ctx, node)

		annotateNode(ctx, node, "")
		DeferCleanup(func(ctx context.Context) {
			annotateNode(ctx, node, "")
		})

		By("Step 1: the annotation of a failure opens an impact of the client in the Incident of the node")
		annotateNode(ctx, node, fmt.Sprintf(
			`{"reason":%q,"status":"CRITICAL","remediationLadder":[{"scope":"NODE","suggestedAction":%q}]}`,
			framework.DefaultReason, framework.DefaultAction))

		Eventually(ctx, func() (*v1alpha1.Impact, error) {
			return healthCheckImpact(ctx, node, framework.DefaultReason)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Entity", BeEmpty()), HaveField("Resolved", false)))

		By("Step 2: the annotation of the end resolves the impact")
		annotateNode(ctx, node, fmt.Sprintf(`{"reason":%q,"status":"RESOLVED"}`, framework.DefaultReason))

		Eventually(ctx, func() (*v1alpha1.Impact, error) {
			return healthCheckImpact(ctx, node, framework.DefaultReason)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(And(Not(BeNil()),
			HaveField("Resolved", true)))
	})
})
