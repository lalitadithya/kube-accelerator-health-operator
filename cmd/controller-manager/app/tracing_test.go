package app_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing/tracingtest"
)

// bearer is the token of a caller of the gRPC API, as the credentials of each call.
type bearer string

// GetRequestMetadata returns the authorization header of the token.
func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (bearer) RequireTransportSecurity() bool {
	return true
}

// create creates object, and deletes it at the end of the spec.
func create(ctx context.Context, object client.Object) {
	GinkgoHelper()

	Expect(env.Client.Create(ctx, object)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed()) })
}

// privilegedToken returns a token of the service account for the audience of the apiserver. A privileged caller of
// the gRPC API needs a token that is bound to a pod of the account on a Node.
func privilegedToken(ctx context.Context, account string) bearer {
	GinkgoHelper()

	create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: account,
		Namespace: metav1.NamespaceDefault}})
	create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: account}})

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: account, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{NodeName: account, ServiceAccountName: account,
			Containers: []corev1.Container{{Name: "reporter", Image: "reporter"}}}}
	create(ctx, pod)

	request, err := env.Clientset.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, account,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{apiserveroptions.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
				UID: pod.UID}}}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(request.Status.Token)
}

// spanOf returns the span of spans with the ID, or a span with no name.
func spanOf(spans []tracingtest.Span, id string) tracingtest.Span {
	for _, span := range spans {
		if span.SpanID == id {
			return span
		}
	}

	return tracingtest.Span{}
}

// The chain of one trace across two processes: an apiserver in the process of the spec, and the quarantine controller
// as its binary. Both send their spans to a collector in the process of the spec, through --tracing-config-file. The
// cleanups run in the reverse order: the controller lifts the quarantine of the Incident before it stops.
var _ = Describe("The trace of a report", func() {
	It("runs from the Report through the write of the Incident to the pass of the quarantine and its API calls",
		func(ctx SpecContext) {
			GinkgoT().Setenv("OTEL_BSP_SCHEDULE_DELAY", tracingtest.ScheduleDelay)

			collector, err := tracingtest.Start(ctx)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(collector.Stop)

			config, err := collector.WriteConfig(GinkgoT().TempDir(), 1000000)
			Expect(err).NotTo(HaveOccurred())

			create(ctx, &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "trace-" + utilrand.String(6)},
				Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{Name: "node-failures",
					Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'"}}},
					Quarantine: &v1alpha1.QuarantineSection{Enabled: true, Cordon: &v1alpha1.Cordon{}}}}}})

			certDir := GinkgoT().TempDir()
			serverKubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
			Expect(err).NotTo(HaveOccurred())

			reporter := "trace-reporter-" + utilrand.String(6)
			server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir,
				apiservertesting.Options{Full: true}, "--grpc-privileged-service-accounts=default:"+reporter,
				"--grpc-primary-rate-limit-enabled=false", "--grpc-secondary-rate-limit-enabled=false",
				"--tracing-config-file="+config)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(server.Stop)

			startReplica("--controller=quarantine", "--leader-elect=false",
				"--leader-elect-resource-namespace="+leaseNamespace, "--tracing-config-file="+config)

			roots := x509.NewCertPool()
			Expect(roots.AppendCertsFromPEM(server.CA)).To(BeTrue())

			conn, err := grpc.NewClient(server.GRPCAddress, grpc.WithTransportCredentials(credentials.NewTLS(
				&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})))
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(conn.Close)

			token := privilegedToken(ctx, reporter)
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "trace-node-" + utilrand.String(6)}}
			create(ctx, node)

			incident := &v1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
				Eventually(func() bool {
					return apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident))
				}).WithContext(ctx).Should(BeTrue())
			})

			_, err = incidentv1.NewIncidentServiceV1Client(conn).Report(ctx, &incidentv1.Incidents{Version: 1,
				Incidents: []*incidentv1.Incident{{
					Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
						Identifier: &incidentv1.Impact_Name{Name: node.Name}, Node: node.Name},
					Agent: "health-check", Reason: "DeviceFellOffBus", Status: incidentv1.IncidentStatus_CRITICAL,
					RecoveryLadder: []*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_NODE,
						SuggestedAction: "REBOOT"}}}}}, grpc.PerRPCCredentials(token))
			Expect(err).NotTo(HaveOccurred())

			Eventually(func(g Gomega) {
				g.Expect(env.Client.Get(ctx, client.ObjectKeyFromObject(incident), incident)).To(Succeed())
				g.Expect(meta.IsStatusConditionTrue(incident.Status.Conditions, v1alpha1.ConditionQuarantined)).
					To(BeTrue())
			}).WithTimeout(time.Minute).Should(Succeed())

			written := tracing.SpanContextOf(incident)
			Expect(written.IsSampled()).To(BeTrue())

			Eventually(func(g Gomega) {
				spans := collector.Trace(written.TraceID().String())

				write := spanOf(spans, written.SpanID().String())
				g.Expect(write.Name).To(Equal(incidentservice.WriteSpanName))
				g.Expect(spanOf(spans, write.ParentSpanID).Name).To(Equal("incident.IncidentServiceV1/Report"))

				var passes []tracingtest.Span

				for _, span := range spans {
					if span.Name == "quarantine.reconcile" && span.ParentSpanID == write.SpanID {
						g.Expect(span.Service).To(Equal("accelerator-health-quarantine"))
						passes = append(passes, span)
					}
				}

				g.Expect(passes).To(ContainElement(HaveField("Events", ContainElement("stage.recorded"))))

				var patches []tracingtest.Span

				for _, span := range spans {
					if span.Name == "HTTP PATCH" && spanOf(passes, span.ParentSpanID).Name != "" {
						patches = append(patches, span)
					}
				}

				g.Expect(patches).NotTo(BeEmpty())
			}).Should(Succeed())
		})
})
