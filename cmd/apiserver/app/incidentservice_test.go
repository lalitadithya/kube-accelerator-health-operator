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
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// fullServer is a whole apiserver with the history on, as its command runs it, with a client of its gRPC API.
type fullServer struct {
	server *apiservertesting.TestServer
	// incidents reports incidents to its gRPC API.
	incidents incidentv1.IncidentServiceV1Client
}

// startFullServer starts a whole apiserver with the history on and the options, and stops it at the end of the
// container.
func startFullServer(ctx context.Context, options apiservertesting.Options) *fullServer {
	GinkgoHelper()

	options.Full = true

	server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, options, "--history-enabled")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	conn, err := grpc.NewClient(server.GRPCAddress, grpc.WithTransportCredentials(insecure.NewCredentials()))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close)

	return &fullServer{server: server, incidents: incidentv1.NewIncidentServiceV1Client(conn)}
}

// newNode creates a Node with a new name, and deletes it and its Incident of the CRD after the spec.
func newNode(ctx context.Context) *corev1.Node {
	GinkgoHelper()

	name := "grpc-" + utilrand.String(6)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, &v1alpha1.Incident{
			ObjectMeta: metav1.ObjectMeta{Name: name}}))).To(Succeed())
	})

	return node
}

// nodeFailure is a critical failure of the node, as a health check reports it.
func nodeFailure(node string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
			Identifier: &incidentv1.Impact_Name{Name: node}, Node: node},
		Agent:  "health-check",
		Reason: "DeviceFellOffBus",
		Status: incidentv1.IncidentStatus_CRITICAL,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}},
	}
}

// report sends the incidents to the gRPC API of the server in one batch.
func (s *fullServer) report(ctx context.Context, incidents ...*incidentv1.Incident) error {
	_, err := s.incidents.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents})

	return err
}

// expectWritten checks the Incident and the IncidentReport of the failure that c reads. The Incident has the UID of
// the Node and the field manager of the service. The report has the name and the hash that the service gives.
func expectWritten(ctx context.Context, c client.Client, node *corev1.Node, failure *incidentv1.Incident) {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(c.Get(ctx, client.ObjectKey{Name: node.Name}, incident)).To(Succeed())
	Expect(incident.Spec.NodeUID).To(Equal(node.UID))
	Expect(incident.Spec.Incidents).To(ConsistOf(HaveField("Type", v1alpha1.IncidentTypeNodeFailed)))
	Expect(incident.ManagedFields).To(ContainElement(HaveField("Manager", incidentservice.FieldManager)))

	want, err := convert.IncidentReport(failure)
	Expect(err).NotTo(HaveOccurred())
	Expect(want.Name).To(HaveLen(12))

	report := &v1alpha1.IncidentReport{}
	Expect(c.Get(ctx, client.ObjectKey{Name: want.Name}, report)).To(Succeed())
	Expect(report.Spec).To(BeComparableTo(want.Spec))
	Expect(report.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, want.Annotations[v1alpha1.HashAnnotation]))
	Expect(report.ManagedFields).To(ContainElement(HaveField("Manager", incidentservice.FieldManager)))
}

// The specs of the incident service in the CRD mode. The apiserver runs as its command runs it. Its gRPC server writes
// the Incidents and then the IncidentReports to the API server of envtest. It has the rights that the chart gives to
// the apiserver.
var _ = Describe("The apiserver with its incident service in the CRD mode", Ordered, func() {
	var (
		full *fullServer
		// admin is the client configuration of the apiserver for a user in system:masters.
		admin *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{})

		var err error

		admin, err = full.server.ClientConfig(env, "apiserver-full-admin", "system:masters")
		Expect(err).NotTo(HaveOccurred())
	})

	It("writes the Incident of the node of a report on its gRPC API, and then the IncidentReport: custom resources",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			Expect(full.report(ctx, failure)).To(Succeed())
			expectWritten(ctx, env.Client, node, failure)
		})

	It("adds the readiness of the gRPC server to /readyz", func(ctx SpecContext) {
		Eventually(ctx, func() string {
			_, body := tryGet(ctx, admin, "/readyz?verbose", "")

			return string(body)
		}).Should(ContainSubstring("[+]grpc ok"))
	})

	// The shutdown stops the gRPC server first, and the API last. A clean shutdown returns no error.
	It("stops its gRPC server and its API at a clean shutdown", func(ctx SpecContext) {
		Expect(full.server.Stop()).To(Succeed())

		connect, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()

		Expect(full.report(connect)).To(HaveOccurred())
		Expect(tryGet(ctx, admin, "/readyz", "")).To(BeZero())
	})
})

// The specs of the incident service in the MongoDB mode. The service writes the Incidents and the IncidentReports
// with the loopback client of the apiserver. The user of the apiserver has no right in the group of the apiserver, as
// in the chart: the loopback user has every right in its own server.
var _ = Describe("The apiserver with its incident service in the MongoDB mode", Ordered, func() {
	var (
		full *fullServer
		// admin is the client configuration of the apiserver for a user in system:masters. served reads the Incidents
		// and the IncidentReports of the apiserver as that user.
		admin  *rest.Config
		served client.Client
	)

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{MongoDB: replicaSet})

		var err error

		admin, err = full.server.AdminConfig(ctx, env, "apiserver-mongodb-full-admin")
		Expect(err).NotTo(HaveOccurred())

		served = incidentsClient(admin)
	})

	It("writes the Incident and then the IncidentReport in its own group, with the loopback client",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			Expect(full.report(ctx, failure)).To(Succeed())
			expectWritten(ctx, served, node, failure)

			// The custom resources do not get the Incident.
			Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: node.Name},
				&v1alpha1.Incident{}))).To(BeTrue())
		})

	It("creates no report for a resend that does not change the Incident", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		Expect(full.report(ctx, failure)).To(Succeed())

		before := &v1alpha1.IncidentReportList{}
		Expect(served.List(ctx, before)).To(Succeed())

		Expect(full.report(ctx, failure)).To(Succeed())

		after := &v1alpha1.IncidentReportList{}
		Expect(served.List(ctx, after)).To(Succeed())
		Expect(after.ResourceVersion).To(Equal(before.ResourceVersion))
		Expect(after.Items).To(HaveLen(len(before.Items)))
	})

	It("adds the readiness of the gRPC server and of the storage to /readyz", func(ctx SpecContext) {
		Eventually(ctx, func() string {
			_, body := tryGet(ctx, admin, "/readyz?verbose", "")

			return string(body)
		}).Should(And(ContainSubstring("[+]grpc ok"), ContainSubstring("[+]storage-incidents ok")))

		code, _ := get(ctx, admin, "/readyz", "")
		Expect(code).To(Equal(http.StatusOK))
	})
})
