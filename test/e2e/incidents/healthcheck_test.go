//go:build e2e

package incidents

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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
	// noHealthCheckPod is the message of a node with no running pod of the client.
	noHealthCheckPod = "no running pod of the health check client on the node %s"
)

// annotateNode sets the annotation of the health check client on the node, or removes it for an empty value.
func annotateNode(ctx context.Context, nodeName, value string) {
	GinkgoHelper()

	err := f.UpdateNode(ctx, nodeName, func(node *corev1.Node) {
		if value == "" {
			delete(node.Annotations, healthCheckAnnotation)

			return
		}

		if node.Annotations == nil {
			node.Annotations = map[string]string{}
		}

		node.Annotations[healthCheckAnnotation] = value
	})
	Expect(err).NotTo(HaveOccurred())
}

// waitForHealthCheckPod waits until a pod of the health check client runs on the node.
func waitForHealthCheckPod(ctx context.Context, nodeName string) {
	GinkgoHelper()

	listOptions := metav1.ListOptions{
		LabelSelector: healthCheckSelector,
		FieldSelector: "spec.nodeName=" + nodeName,
	}
	hasRunningPod := ContainElement(HaveField("Status.Phase", corev1.PodRunning))

	Eventually(ctx, func(g Gomega) {
		pods, err := f.Clientset.CoreV1().
			Pods(framework.Namespace).
			List(ctx, listOptions)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(pods.Items).To(hasRunningPod, noHealthCheckPod, nodeName)
	}).
		WithTimeout(framework.Timeout).
		WithPolling(framework.Interval).
		Should(Succeed())
}

// healthCheckImpact returns the impact of the reason of the health check client in the Incident of the node, or nil.
func healthCheckImpact(ctx context.Context, nodeName, reason string) (*incidentv1alpha1.Impact, error) {
	incident, err := f.GetIncident(ctx, nodeName)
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
		"resolves the impact",
		func(ctx SpecContext) {
			nodeName := f.SelectNode(ctx, framework.Real)
			waitForHealthCheckPod(ctx, nodeName)

			annotateNode(ctx, nodeName, "")
			DeferCleanup(func(ctx context.Context) {
				annotateNode(ctx, nodeName, "")
			})

			By("Step 1: the annotation of a failure opens an impact of the client in the Incident of the node")
			annotateNode(ctx, nodeName, fmt.Sprintf(
				`{"reason":%q,"status":"CRITICAL","remediationLadder":[{"scope":"NODE","suggestedAction":%q}]}`,
				framework.DefaultReason,
				framework.DefaultAction,
			))

			Eventually(ctx, func() (*incidentv1alpha1.Impact, error) {
				return healthCheckImpact(ctx, nodeName, framework.DefaultReason)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(And(Not(BeNil()), HaveField("Entity", BeEmpty()), HaveField("Resolved", false)))

			By("Step 2: the annotation of the end resolves the impact")
			annotateNode(ctx, nodeName, fmt.Sprintf(`{"reason":%q,"status":"RESOLVED"}`, framework.DefaultReason))

			Eventually(ctx, func() (*incidentv1alpha1.Impact, error) {
				return healthCheckImpact(ctx, nodeName, framework.DefaultReason)
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(And(Not(BeNil()), HaveField("Resolved", true)))
		})
})
