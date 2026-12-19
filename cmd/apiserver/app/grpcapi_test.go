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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
)

// servedCertificate returns the certificate that the address serves, after a TLS handshake that checks it with the
// CA. A gRPC server needs the protocol h2 of ALPN.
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

// podToken creates a ServiceAccount that no flag allowlists, and its pod on node. It returns the token of the pod for
// the audience of the apiserver, as the kubelet gets it for a projected volume: the token names node.
func podToken(ctx context.Context, node *corev1.Node) bearer {
	GinkgoHelper()

	name := "health-check-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{NodeName: node.Name, ServiceAccountName: name,
			Containers: []corev1.Container{{Name: "health-check", Image: "health-check"}}}}

	for _, object := range []client.Object{account, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) { Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed()) })
	}

	request, err := env.Clientset.CoreV1().ServiceAccounts(metav1.NamespaceDefault).CreateToken(ctx, name,
		&authenticationv1.TokenRequest{Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{apiserveroptions.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{Kind: "Pod", APIVersion: "v1", Name: pod.Name,
				UID: pod.UID}}}, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(request.Status.Token)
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

// incidentReasons returns the reasons of the open failures of the Incident of the node in the API server of envtest.
// A resolved failure keeps the impact of its last failure, so the helper skips it.
func incidentReasons(ctx context.Context, node string) []string {
	GinkgoHelper()

	incident := &v1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: node}, incident)).To(Succeed())

	var reasons []string

	for _, entry := range stage.OpenEntries(&incident.Spec) {
		for _, impact := range entry.Impact {
			reasons = append(reasons, impact.Reasons...)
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

		Expect(full.reportAs(ctx, "", nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
		Expect(full.reportAs(ctx, "not-a-token", nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
		Expect(full.reportAs(ctx, accountToken(ctx, reporterAccount, "another-service"), nodeFailure(node.Name))).
			To(haveCode(codes.Unauthenticated))
		expectNoIncident(ctx, node.Name)
	})

	It("lets the token of a pod report for the node of the pod, and refuses it for another node with "+
		"PermissionDenied, with no write", func(ctx SpecContext) {
		own, other := newNode(ctx), newNode(ctx)
		token := podToken(ctx, own)

		Expect(full.reportAs(ctx, token, nodeFailure(own.Name))).To(Succeed())
		Expect(incidentReasons(ctx, own.Name)).To(ConsistOf("DeviceFellOffBus"))

		Expect(full.reportAs(ctx, token, nodeFailure(other.Name))).To(haveCode(codes.PermissionDenied))
		expectNoIncident(ctx, other.Name)
	})

	It("refuses the token of a service account with no pod with PermissionDenied, also of the account that a flag "+
		"allowlists: a privileged account may report for each node, but only with the token of a scheduled pod",
		func(ctx SpecContext) {
			node := newNode(ctx)

			for _, account := range []string{"script", reporterAccount} {
				Expect(full.reportAs(ctx, accountToken(ctx, account, apiserveroptions.DefaultTokenAudience),
					nodeFailure(node.Name))).To(haveCode(codes.PermissionDenied), account)
				expectNoIncident(ctx, node.Name)
			}

			Expect(full.reportAs(ctx, full.reporter, nodeFailure(node.Name))).To(Succeed())
		})

	// A CRITICAL or WARNING incident must suggest at least one remediation action. An incident that needs no
	// remediation goes as INFO, or the policy turns the remediation off.
	It("refuses a critical or warning incident with no action with InvalidArgument, and accepts it as INFO or "+
		"RESOLVED", func(ctx SpecContext) {
		node := newNode(ctx)
		noAction := nodeFailure(node.Name)
		noAction.RecoveryLadder = nil

		err := full.report(ctx, noAction)
		Expect(err).To(haveCode(codes.InvalidArgument))
		Expect(status.Convert(err).Message()).To(ContainSubstring("report an incident that needs no remediation as " +
			"INFO, or turn the remediation off in the policy"))

		noAction.Status = incidentv1.IncidentStatus_WARNING
		noAction.RecoveryLadder = []*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_NODE}}
		Expect(full.report(ctx, noAction)).To(haveCode(codes.InvalidArgument))
		expectNoIncident(ctx, node.Name)

		noAction.RecoveryLadder = nil
		for _, accepted := range []incidentv1.IncidentStatus{incidentv1.IncidentStatus_INFO,
			incidentv1.IncidentStatus_RESOLVED} {
			noAction.Status = accepted
			Expect(full.report(ctx, noAction)).To(Succeed())
		}
	})

	// The incident service keeps the entity, the reasons and the recovery ladder of a failure after its resolution,
	// and sets only its status to False. A later report of the end changes nothing.
	It("keeps the impact of a failure after its resolution, with the status False", func(ctx SpecContext) {
		node := newNode(ctx)
		Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())

		open := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, open)).To(Succeed())

		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED
		Expect(full.report(ctx, recovered)).To(Succeed())

		resolved := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, resolved)).To(Succeed())
		Expect(resolved.Spec.Incidents).To(HaveExactElements(And(HaveField("Status", metav1.ConditionFalse),
			HaveField("Message", "Resolved"), HaveField("Impact", open.Spec.Incidents[0].Impact))))
		Expect(incidentReasons(ctx, node.Name)).To(BeEmpty())

		Expect(full.report(ctx, recovered)).To(Succeed())

		again := &v1alpha1.Incident{}
		Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, again)).To(Succeed())
		Expect(again.ResourceVersion).To(Equal(resolved.ResourceVersion), "a resolved failure does not change")
	})

	// The flags turn off each limit: no interceptor counts the requests, or takes a token.
	It("has no rate limit when the limits are off: a node sends more than 2 requests in a minute, and an impact "+
		"changes its state more than 2 times in 5 minutes", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED

		for _, incident := range []*incidentv1.Incident{failure, recovered, failure, recovered, failure} {
			Expect(full.report(ctx, incident)).To(Succeed())
		}

		Expect(incidentReasons(ctx, node.Name)).To(ConsistOf("DeviceFellOffBus"))
	})
})

// A whole apiserver with the primary limit of the design: 2 requests a minute for each node. The secondary limit is
// off. Each spec reports for new nodes, so the specs do not share limits.
var _ = Describe("The primary rate limits of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, "--grpc-primary-rate-limit-enabled=true")
	})

	It("refuses the third request of a node in a minute with ResourceExhausted, and writes nothing of it",
		func(ctx SpecContext) {
			node := newNode(ctx)

			Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())
			Expect(full.report(ctx, withReason(nodeFailure(node.Name), "GpuXidError"))).To(Succeed())
			Expect(full.report(ctx, withReason(nodeFailure(node.Name), "NvLinkDown"))).
				To(haveCode(codes.ResourceExhausted))
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf("DeviceFellOffBus", "GpuXidError"))
		})

	// The INFO tier has a bucket of its own for each node: 4 requests a minute.
	It("refuses the fifth INFO request of a node in a minute, and keeps the requests of the main tier of the node",
		func(ctx SpecContext) {
			node := newNode(ctx)
			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO

			for range 4 {
				Expect(full.report(ctx, info)).To(Succeed())
			}

			Expect(full.report(ctx, info)).To(haveCode(codes.ResourceExhausted))
			Expect(full.report(ctx, nodeFailure(node.Name))).To(Succeed())
			Expect(incidentReasons(ctx, node.Name)).To(ConsistOf("DeviceFellOffBus"))
		})

	// The interceptors run in the order authentication, authorization, primary limits, secondary limits.
	It("uses no request of a node for a request that fails the authentication or the authorization",
		func(ctx SpecContext) {
			own, other := newNode(ctx), newNode(ctx)
			token := podToken(ctx, own)

			for range 3 {
				Expect(full.reportAs(ctx, "", nodeFailure(own.Name))).To(haveCode(codes.Unauthenticated))
				Expect(full.reportAs(ctx, token, nodeFailure(other.Name))).To(haveCode(codes.PermissionDenied))
			}

			Expect(full.reportAs(ctx, token, nodeFailure(own.Name))).To(Succeed())
			Expect(full.reportAs(ctx, token, withReason(nodeFailure(own.Name), "GpuXidError"))).To(Succeed())
			Expect(full.reportAs(ctx, token, withReason(nodeFailure(own.Name), "NvLinkDown"))).
				To(haveCode(codes.ResourceExhausted))
		})
})

// A whole apiserver with the secondary limit of the design: 2 state changes of each impact in 5 minutes. The primary
// limit is off, so that one node can send more than 2 requests in a minute.
var _ = Describe("The secondary rate limits of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, "--grpc-secondary-rate-limit-enabled=true")
	})

	// While an impact has no token left, the interceptor refuses each report of it, also a resend.
	It("refuses the third state change of an impact in 5 minutes with ResourceExhausted, and writes nothing of it; "+
		"a resend that changes nothing does not count", func(ctx SpecContext) {
		node := newNode(ctx)
		failure := nodeFailure(node.Name)
		recovered := nodeFailure(node.Name)
		recovered.Status = incidentv1.IncidentStatus_RESOLVED

		for _, incident := range []*incidentv1.Incident{failure, failure, failure, recovered} {
			Expect(full.report(ctx, incident)).To(Succeed())
		}

		Expect(full.report(ctx, failure)).To(haveCode(codes.ResourceExhausted))
		Expect(incidentReasons(ctx, node.Name)).To(BeEmpty())
	})
})
