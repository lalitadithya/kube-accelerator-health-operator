package app_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/url"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// servedCertificate returns the certificate that the address serves, after a TLS handshake with h2 and the CA.
func servedCertificate(ctx context.Context, address string, ca []byte) *x509.Certificate {
	GinkgoHelper()

	roots := x509.NewCertPool()
	Expect(roots.AppendCertsFromPEM(ca)).To(BeTrue())

	dialer := &tls.Dialer{Config: &tls.Config{RootCAs: roots, NextProtos: []string{"h2"}, MinVersion: tls.VersionTLS12}}

	var certificate *x509.Certificate

	Eventually(ctx, func() error {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return err
		}
		defer conn.Close()

		tlsConn, ok := conn.(*tls.Conn)
		Expect(ok).To(BeTrue())
		certificate = tlsConn.ConnectionState().PeerCertificates[0]

		return nil
	}).Should(Succeed())

	return certificate
}

// podToken returns the token of a new pod on node for a new service account with no privilege, and its username.
func podToken(ctx context.Context, node *corev1.Node) (bearer, string) {
	GinkgoHelper()

	name := "health-check-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{NodeName: node.Name, ServiceAccountName: name,
			Containers: []corev1.Container{{Name: "health-check", Image: "health-check"}}}}

	for _, object := range []client.Object{account, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{apiserveroptions.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
				UID: pod.UID}}}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(request.Status.Token), "system:serviceaccount:" + account.Namespace + ":" + account.Name
}

// haveCode succeeds for a gRPC error with the code.
func haveCode(code codes.Code) OmegaMatcher {
	return WithTransform(status.Code, Equal(code))
}

// expectNoIncident checks that the API server of envtest has no Incident of the node.
func expectNoIncident(ctx context.Context, node string) {
	GinkgoHelper()

	Expect(apierrors.IsNotFound(env.Client.Get(ctx, client.ObjectKey{Name: node}, &v1alpha1.Incident{}))).To(BeTrue())
}

// incidentReasons returns the reasons <agent>/<Reason> of the open impacts of the Incident of the node in envtest.
func incidentReasons(ctx context.Context, node string) []string {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: node}, incident)).To(Succeed())

	var reasons []string

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if !impact.Resolved {
				reasons = append(reasons, impact.Reason)
			}
		}
	}

	return reasons
}

// withReason returns the failure of the node with another reason.
func withReason(failure *incidentv1.Incident, reason string) *incidentv1.Incident {
	failure.Reason = reason

	return failure
}

// The gRPC API of a whole apiserver in the CRD mode, with no rate limits. Each spec reports for new nodes.
var _ = Describe("The incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{})
	})

	It("serves the certificate of its secure port on its gRPC port: one certificate for both", func(ctx SpecContext) {
		secure, err := url.Parse(full.server.URL)
		Expect(err).NotTo(HaveOccurred())

		Expect(servedCertificate(ctx, full.server.GRPCAddress, full.server.CA).Raw).To(Equal(
			servedCertificate(ctx, secure.Host, full.server.CA).Raw))
	})

	It("refuses a request with no token, with a token that is not a token, and with a token for another audience, "+
		"with Unauthenticated", func(ctx SpecContext) {
		node := newNode(ctx)

		Expect(full.reportAs(ctx, "", node.Name, nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
		Expect(full.reportAs(ctx, "not-a-token", node.Name, nodeFailure(node.Name))).
			To(haveCode(codes.Unauthenticated))
		Expect(full.reportAs(ctx, accountToken(ctx, reporterAccount, "another-service"), node.Name,
			nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
		expectNoIncident(ctx, node.Name)
	})

	It("lets the token of a pod report for the node of the pod as its agent, and refuses another node: in the "+
		"metadata with PermissionDenied, in an impact with InvalidArgument, with no write", func(ctx SpecContext) {
		own, other := newNode(ctx), newNode(ctx)
		token, agent := podToken(ctx, own)

		Expect(full.reportAs(ctx, token, "", nodeFailure(own.Name))).To(Succeed())
		Expect(full.reportAs(ctx, token, own.Name, withReason(nodeFailure(own.Name), "GpuXidError"))).To(Succeed())
		Expect(incidentReasons(ctx, own.Name)).To(ConsistOf(agent+"/DeviceFellOffBus", agent+"/GpuXidError"))

		Expect(full.reportAs(ctx, token, other.Name, nodeFailure(other.Name))).To(haveCode(codes.PermissionDenied))
		Expect(full.reportAs(ctx, token, "", nodeFailure(other.Name))).To(haveCode(codes.InvalidArgument))
		expectNoIncident(ctx, other.Name)
	})

	It("refuses the token of a service account with no pod with PermissionDenied, also of the account that a flag "+
		"allowlists: a privileged account may report for each node, but only with the token of a scheduled pod, "+
		"and with the node of the call in the metadata", func(ctx SpecContext) {
		node := newNode(ctx)

		for _, account := range []string{"script", reporterAccount} {
			Expect(full.reportAs(ctx, accountToken(ctx, account, apiserveroptions.DefaultTokenAudience), node.Name,
				nodeFailure(node.Name))).To(haveCode(codes.PermissionDenied), account)
			expectNoIncident(ctx, node.Name)
		}

		err := full.reportAs(ctx, full.reporter, "", nodeFailure(node.Name))
		Expect(err).To(haveCode(codes.InvalidArgument))
		Expect(status.Convert(err).Message()).To(ContainSubstring(incidentv1.NodeMetadataKey))
		expectNoIncident(ctx, node.Name)

		Expect(full.reportAs(ctx, full.reporter, node.Name, nodeFailure(node.Name))).To(Succeed())
		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent + "/DeviceFellOffBus"))
	})

	It("refuses a critical or warning incident with no action with InvalidArgument, and accepts it as INFO or "+
		"RESOLVED", func(ctx SpecContext) {
		node := newNode(ctx)
		noAction := nodeFailure(node.Name)
		noAction.RemediationLadder = nil

		err := full.report(ctx, node.Name, noAction)
		Expect(err).To(haveCode(codes.InvalidArgument))
		Expect(status.Convert(err).Message()).To(ContainSubstring("report an incident that needs no remediation as " +
			"INFO, or turn the remediation off in the policy"))

		noAction.Status = incidentv1.IncidentStatus_WARNING
		noAction.RemediationLadder = []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE}}
		Expect(full.report(ctx, node.Name, noAction)).To(haveCode(codes.InvalidArgument))
		expectNoIncident(ctx, node.Name)

		noAction.RemediationLadder = nil
		for _, accepted := range []incidentv1.IncidentStatus{incidentv1.IncidentStatus_INFO,
			incidentv1.IncidentStatus_RESOLVED} {
			noAction.Status = accepted
			Expect(full.report(ctx, node.Name, noAction)).To(Succeed())
		}
	})

	It("keeps the impact of a failure after its resolution, with resolved true", func(ctx SpecContext) {
		node := newNode(ctx)
		Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

		open := entryOf(getIncident(ctx, env.Client, node.Name), v1alpha1.IncidentTypeNodeFailed)

		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED
		Expect(full.report(ctx, node.Name, recovered)).To(Succeed())

		want := open.Impact[0]
		want.Resolved = true

		resolved := getIncident(ctx, env.Client, node.Name)
		Expect(entryOf(resolved, v1alpha1.IncidentTypeNodeFailed)).To(And(HaveField("Selector", open.Selector),
			HaveField("Impact", HaveExactElements(want))))
		Expect(incidentReasons(ctx, node.Name)).To(BeEmpty())

		Expect(full.report(ctx, node.Name, recovered)).To(Succeed())
		Expect(getIncident(ctx, env.Client, node.Name).ResourceVersion).To(Equal(resolved.ResourceVersion),
			"a resolved failure does not change")
	})

	It("has no rate limit when the limits are off: a node sends more than 2 requests in a minute, and an impact "+
		"changes its state more than 2 times in 5 minutes", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED

		for _, incident := range []*incidentv1.Incident{failure, recovered, failure, recovered, failure} {
			Expect(full.report(ctx, node.Name, incident)).To(Succeed())
		}

		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent + "/DeviceFellOffBus"))
	})
})

// A whole apiserver with only the primary limit of the design: 2 requests a minute for each node.
var _ = Describe("The primary rate limits of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, "--grpc-primary-rate-limit-enabled=true")
	})

	It("refuses the third request of a node in a minute with ResourceExhausted, and writes nothing of it",
		func(ctx SpecContext) {
			node := newNode(ctx)

			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
			Expect(full.report(ctx, node.Name, withReason(nodeFailure(node.Name), "GpuXidError"))).To(Succeed())
			Expect(full.report(ctx, node.Name, withReason(nodeFailure(node.Name), "NvLinkDown"))).
				To(haveCode(codes.ResourceExhausted))
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent+"/DeviceFellOffBus",
				reporterAgent+"/GpuXidError"))
		})

	It("refuses the fifth INFO request of a node in a minute, and keeps the requests of the main tier of the node",
		func(ctx SpecContext) {
			node := newNode(ctx)
			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO

			for range 4 {
				Expect(full.report(ctx, node.Name, info)).To(Succeed())
			}

			Expect(full.report(ctx, node.Name, info)).To(haveCode(codes.ResourceExhausted))
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf(reporterAgent + "/DeviceFellOffBus"))
		})

	It("uses no request of a node for a request that fails the authentication or the authorization",
		func(ctx SpecContext) {
			own, other := newNode(ctx), newNode(ctx)
			token, _ := podToken(ctx, own)

			for range 3 {
				Expect(full.reportAs(ctx, "", own.Name, nodeFailure(own.Name))).To(haveCode(codes.Unauthenticated))
				Expect(full.reportAs(ctx, token, other.Name, nodeFailure(other.Name))).
					To(haveCode(codes.PermissionDenied))
			}

			Expect(full.reportAs(ctx, token, "", nodeFailure(own.Name))).To(Succeed())
			Expect(full.reportAs(ctx, token, "", withReason(nodeFailure(own.Name), "GpuXidError"))).To(Succeed())
			Expect(full.reportAs(ctx, token, "", withReason(nodeFailure(own.Name), "NvLinkDown"))).
				To(haveCode(codes.ResourceExhausted))
		})
})

// A whole apiserver with only the secondary limit of the design: 2 state changes of each impact in 5 minutes.
var _ = Describe("The secondary rate limits of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, "--grpc-secondary-rate-limit-enabled=true")
	})

	It("refuses the third state change of an impact in 5 minutes with ResourceExhausted, and writes nothing of it; "+
		"a resend that changes nothing does not count", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED

		for _, incident := range []*incidentv1.Incident{failure, failure, failure, recovered} {
			Expect(full.report(ctx, node.Name, incident)).To(Succeed())
		}

		Expect(full.report(ctx, node.Name, failure)).To(haveCode(codes.ResourceExhausted))
		Expect(incidentReasons(ctx, node.Name)).To(BeEmpty())
	})
})
