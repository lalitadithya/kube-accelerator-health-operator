package app_test

import (
	"context"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The specs of the incident service in the apiserver. The apiserver runs as its command runs it. Its gRPC server
// writes the Incidents to the API server of envtest, with the rights that the chart gives to the apiserver. Its
// history writes the IncidentReports in process.
var _ = Describe("The apiserver with its incident service", Ordered, func() {
	var (
		// server is the whole apiserver, and admin its client configuration for a user in system:masters.
		server *apiservertesting.TestServer
		admin  *rest.Config
		// incidents reports incidents to its gRPC API.
		incidents incidentv1.IncidentServiceV1Client
	)

	BeforeAll(func(ctx SpecContext) {
		var err error

		server, err = apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir,
			apiservertesting.Options{Full: true})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(server.Stop)

		admin, err = server.AdminConfig(ctx, env, "apiserver-full-admin")
		Expect(err).NotTo(HaveOccurred())

		conn, err := grpc.NewClient(server.GRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(conn.Close)

		incidents = incidentv1.NewIncidentServiceV1Client(conn)
	})

	It("writes the Incident of the node of a report on its gRPC API, and then the IncidentReport in process",
		func(ctx SpecContext) {
			name := "grpc-" + utilrand.String(6)
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
			Expect(env.Client.Create(ctx, node)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{
					ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
			})

			failure := &incidentv1.Incident{
				Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
					Identifier: &incidentv1.Impact_Name{Name: name}, Node: name},
				Agent:  "health-check",
				Reason: "DeviceFellOffBus",
				Status: incidentv1.IncidentStatus_CRITICAL,
				RecoveryLadder: []*incidentv1.RecoveryStep{
					{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}},
			}

			_, err := incidents.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: []*incidentv1.Incident{failure}})
			Expect(err).NotTo(HaveOccurred())

			// The reply comes after the write of the Incident, with the UID of the Node and the field manager of the
			// service.
			incident := &v1alpha1.Incident{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: name}, incident)).To(Succeed())
			Expect(incident.Spec.NodeUID).To(Equal(node.UID))
			Expect(incident.Spec.Incidents).To(ConsistOf(HaveField("Type", v1alpha1.IncidentTypeNodeFailed)))
			Expect(incident.ManagedFields).To(ContainElement(HaveField("Manager", "incident-service")))

			spec, err := convert.IncidentReportSpec(failure)
			Expect(err).NotTo(HaveOccurred())

			hash, err := v1alpha1.Hash(&spec)
			Expect(err).NotTo(HaveOccurred())

			report := &v1alpha1.IncidentReport{}
			Eventually(func() error {
				return groupClient(admin).Get().Resource("incidentreports").Name(hash[:v1alpha1.NameLength]).
					Do(ctx).Into(report)
			}).Should(Succeed())
			Expect(report.Spec).To(BeComparableTo(spec))
			Expect(report.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hash))
		})

	It("adds the readiness of the gRPC server to /readyz", func(ctx SpecContext) {
		code, body := get(ctx, admin, "/readyz?verbose", "")
		Expect(code).To(Equal(http.StatusOK), string(body))
		Expect(string(body)).To(ContainSubstring("[+]grpc ok"))
	})

	// The shutdown stops the gRPC server first, and the API last. A clean shutdown returns no error.
	It("stops its gRPC server and its API at a clean shutdown", func(ctx SpecContext) {
		Expect(server.Stop()).To(Succeed())

		connect, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()

		_, err := incidents.Report(connect, &incidentv1.Incidents{Version: 1})
		Expect(err).To(HaveOccurred())
		Expect(tryGet(ctx, admin, "/readyz", "")).To(BeZero())
	})
})
