package app_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// reporterAccount is the service account in the namespace default that the whole apiservers of the specs allowlist:
// a privileged caller, which may report for each node.
const reporterAccount = "incident-reporter"

// bearer is the token of a caller, as gRPC credentials of each call. The gRPC API needs TLS for them.
type bearer string

// GetRequestMetadata returns the authorization header of the token.
func (b bearer) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// RequireTransportSecurity tells gRPC to send the token only over TLS.
func (bearer) RequireTransportSecurity() bool {
	return true
}

// accountToken returns a token of the service account in the namespace default for the audience, from the
// TokenRequest API. It creates the account when it does not exist. The token is bound to no pod, so it names no node.
func accountToken(ctx context.Context, account, audience string) bearer {
	GinkgoHelper()

	Expect(client.IgnoreAlreadyExists(env.Client.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: account, Namespace: metav1.NamespaceDefault}}))).To(Succeed())

	request, err := env.Clientset.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, account,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{Audiences: []string{audience}}},
		metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(request.Status.Token)
}

// reporterToken returns a token of the service account in the namespace default for the audience of the apiserver.
// The token is bound to a pod of the account on a new Node, as a privileged caller needs: the kube-apiserver puts the
// pod and the node in the token. It creates the account when it does not exist, and deletes the pod and the Node at the
// end of the container.
func reporterToken(ctx context.Context, account string) bearer {
	GinkgoHelper()

	Expect(client.IgnoreAlreadyExists(env.Client.Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{
		Name: account, Namespace: metav1.NamespaceDefault}}))).To(Succeed())

	name := account + "-" + utilrand.String(6)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{NodeName: name, ServiceAccountName: account,
			Containers: []corev1.Container{{Name: "reporter", Image: "reporter"}}}}

	for _, object := range []client.Object{node, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, account,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{apiserveroptions.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
				UID: pod.UID}}}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(request.Status.Token)
}

// fullServer is a whole apiserver with the history on, as its command runs it, with a client of its gRPC API.
type fullServer struct {
	server *apiservertesting.TestServer
	// incidents reports incidents to its gRPC API, over TLS with the certificate of the apiserver.
	incidents incidentv1.IncidentServiceV1Client
	// reporter is the token of the privileged caller of report: the token of a scheduled pod of reporterAccount.
	reporter bearer
}

// startFullServer starts a whole apiserver with the history on, the options and the flags, and stops it at the end of
// the container. The apiserver allowlists reporterAccount. Its rate limits are off: a container that tests a limit
// turns it on with a flag.
func startFullServer(ctx context.Context, options apiservertesting.Options, flags ...string) *fullServer {
	GinkgoHelper()

	options.Full = true

	server, err := apiservertesting.StartTestServer(ctx, serverKubeconfig, certDir, options, append([]string{
		"--history-enabled", "--grpc-privileged-service-accounts=default:" + reporterAccount,
		"--grpc-primary-rate-limit-enabled=false", "--grpc-secondary-rate-limit-enabled=false"}, flags...)...)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(server.Stop)

	roots := x509.NewCertPool()
	Expect(roots.AppendCertsFromPEM(server.CA)).To(BeTrue())

	conn, err := grpc.NewClient(server.GRPCAddress, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
		RootCAs: roots, MinVersion: tls.VersionTLS12})))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close)

	return &fullServer{server: server, incidents: incidentv1.NewIncidentServiceV1Client(conn),
		reporter: reporterToken(ctx, reporterAccount)}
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

// report sends the incidents to the gRPC API of the server in one batch, as the privileged caller.
func (s *fullServer) report(ctx context.Context, incidents ...*incidentv1.Incident) error {
	return s.reportAs(ctx, s.reporter, incidents...)
}

// reportAs sends the incidents in one batch with the token, or with no token for an empty token.
func (s *fullServer) reportAs(ctx context.Context, token bearer, incidents ...*incidentv1.Incident) error {
	var opts []grpc.CallOption
	if token != "" {
		opts = append(opts, grpc.PerRPCCredentials(token))
	}

	_, err := s.incidents.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents}, opts...)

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
