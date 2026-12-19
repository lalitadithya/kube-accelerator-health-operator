//go:build e2e

package apiserver

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// healthCheckSelector selects the pods of the DaemonSet of the health check client of the Tiltfile.
const healthCheckSelector = "app.kubernetes.io/name=health-check-client"

// The incident gRPC API of the apiserver, through a port forward and TLS with the CA bundle of the chart. The client
// of the framework sends the token of the pod of an allowlisted service account. These specs send other tokens.
var _ = Describe("The incident gRPC API of the apiserver", func() {
	It("refuses a report with no token with Unauthenticated", func(ctx SpecContext) {
		err := f.TryReportAs(ctx, "", framework.NewIncident("e2e-no-token-node"))
		Expect(status.Code(err)).To(Equal(codes.Unauthenticated), "%v", err)
	})

	It("refuses the token of a pod of a health check for another node with PermissionDenied", func(ctx SpecContext) {
		pods, err := f.Clientset.CoreV1().Pods(framework.Namespace).List(ctx,
			metav1.ListOptions{LabelSelector: healthCheckSelector})
		Expect(err).NotTo(HaveOccurred())

		var pod *corev1.Pod

		for i := range pods.Items {
			if pods.Items[i].Status.Phase == corev1.PodRunning && pods.Items[i].Spec.NodeName != "" {
				pod = &pods.Items[i]

				break
			}
		}

		Expect(pod).NotTo(BeNil(), "no running pod of the health check client: start the environment with Tilt")

		token, err := f.Incidents.PodToken(ctx, pod)
		Expect(err).NotTo(HaveOccurred())

		err = f.TryReportAs(ctx, token, framework.NewIncident(otherNode(ctx, pod.Spec.NodeName)).
			WithReason("E2EPermissionDenied"))
		Expect(status.Code(err)).To(Equal(codes.PermissionDenied), "%v", err)
	})

	// The reports end a failure that no node has, so they change no Incident.
	It("refuses the token of the allowlisted service account with no pod with PermissionDenied, and takes its token "+
		"of a scheduled pod for another node", func(ctx SpecContext) {
		reporter, err := f.Clientset.CoreV1().Pods(framework.Namespace).Get(ctx, framework.ReporterPod, getOptions)
		Expect(err).NotTo(HaveOccurred(), "the pod of the reports: start the environment with E2E=1")
		Expect(reporter.Spec.NodeName).NotTo(BeEmpty())

		resolved := framework.NewIncident(otherNode(ctx, reporter.Spec.NodeName)).WithReason("E2EPrivileged").
			Resolved()

		unbound, err := f.Clientset.CoreV1().ServiceAccounts(framework.Namespace).CreateToken(ctx,
			framework.ReporterServiceAccount, &authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
				Audiences: []string{framework.TokenAudience}}}, metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		err = f.TryReportAs(ctx, unbound.Status.Token, resolved)
		Expect(status.Code(err)).To(Equal(codes.PermissionDenied), "%v", err)
		Expect(status.Convert(err).Message()).To(ContainSubstring("may name other nodes only with a pod-bound token"))

		bound, err := f.Incidents.PodToken(ctx, reporter)
		Expect(err).NotTo(HaveOccurred())
		Expect(f.TryReportAs(ctx, bound, resolved)).To(Succeed())
	})

	It("has an APIService that checks the certificate of the apiserver with the CA bundle of the chart",
		func(ctx SpecContext) {
			mongoDBOnly()

			apiService := &unstructured.Unstructured{}
			apiService.SetGroupVersionKind(apiServiceGVK)
			Expect(f.Client.Get(ctx, client.ObjectKey{Name: apiServiceName}, apiService)).To(Succeed())

			caBundle, _, err := unstructured.NestedString(apiService.Object, "spec", "caBundle")
			Expect(err).NotTo(HaveOccurred())
			Expect(caBundle).NotTo(BeEmpty())

			skip, _, err := unstructured.NestedBool(apiService.Object, "spec", "insecureSkipTLSVerify")
			Expect(err).NotTo(HaveOccurred())
			Expect(skip).To(BeFalse())
		})
})

// otherNode returns the name of a Node that is not the node.
func otherNode(ctx context.Context, node string) string {
	GinkgoHelper()

	nodes, err := f.Clientset.CoreV1().Nodes().List(ctx, metav1.ListOptions{})
	Expect(err).NotTo(HaveOccurred())

	for _, other := range nodes.Items {
		if other.Name != node {
			return other.Name
		}
	}

	Fail("the cluster has no Node other than " + node)

	return ""
}
