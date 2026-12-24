//go:build e2e

package apiserver

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// healthCheckSelector selects the pods of the DaemonSet of the health check client of the Tiltfile.
const healthCheckSelector = "app.kubernetes.io/name=health-check-client"

// The incident gRPC API of the apiserver, through a port forward and TLS with the CA bundle of the chart.
var _ = Describe("The incident gRPC API of the apiserver", func() {
	It("refuses the token of a pod of a health check for another node with PermissionDenied", func(ctx SpecContext) {
		pods, err := f.Clientset.CoreV1().
			Pods(framework.Namespace).
			List(ctx, metav1.ListOptions{LabelSelector: healthCheckSelector})
		Expect(err).NotTo(HaveOccurred())

		var pod *corev1.Pod

		for i := range pods.Items {
			runningOnNode := pods.Items[i].Status.Phase == corev1.PodRunning && pods.Items[i].Spec.NodeName != ""
			if runningOnNode {
				pod = &pods.Items[i]

				break
			}
		}

		Expect(pod).NotTo(BeNil(), "no running pod of the health check client")

		token, _, err := f.Incidents.PodToken(ctx, pod)
		Expect(err).NotTo(HaveOccurred())

		incident := framework.NewIncident(otherNode(ctx, pod.Spec.NodeName)).WithReason("E2EPermissionDenied")

		err = f.TryReportAs(ctx, token, incident)
		Expect(status.Code(err)).To(Equal(codes.PermissionDenied), "%v", err)

		refusal := fmt.Sprintf("may report only for the node %q of its token", pod.Spec.NodeName)
		Expect(status.Convert(err).Message()).To(ContainSubstring(refusal))
	})
})

// otherNode returns the name of a Node that is not the node.
func otherNode(ctx context.Context, nodeName string) string {
	GinkgoHelper()

	nodes, err := f.Clientset.CoreV1().
		Nodes().
		List(ctx, metav1.ListOptions{})
	Expect(err).NotTo(HaveOccurred())

	for _, other := range nodes.Items {
		if other.Name != nodeName {
			return other.Name
		}
	}

	Fail("the cluster has no Node other than " + nodeName)

	return ""
}
