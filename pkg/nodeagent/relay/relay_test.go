package relay_test

import (
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodeagent/relay"
)

// reason is the reason of the incidents of the specs.
const reason = "DeviceFellOffBus"

// nodeAgent creates an account with the Role and its pod on a new Node, and returns the Node, token file and agent.
func nodeAgent(ctx context.Context, role string) (*corev1.Node, string, string) {
	GinkgoHelper()

	name := "node-agent-" + utilrand.String(6)
	account := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: apiservertesting.ReleaseNamespace,
		},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: apiservertesting.ReleaseNamespace},
		Spec: corev1.PodSpec{
			NodeName:           name,
			ServiceAccountName: name,
			Containers:         []corev1.Container{{Name: "node-agent", Image: "node-agent"}},
		},
	}

	for _, object := range []client.Object{account, node, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	DeferCleanup(func(ctx SpecContext) {
		incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	binding, err := apiservertesting.BindRole(ctx, env, apiservertesting.ReleaseNamespace, name, role)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
	})

	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{apiserveroptions.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}

	tokenResponse, err := env.Clientset.CoreV1().
		ServiceAccounts(apiservertesting.ReleaseNamespace).
		CreateToken(ctx, name, tokenRequest, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	tokenFile := filepath.Join(GinkgoT().TempDir(), "token")
	Expect(os.WriteFile(tokenFile, []byte(tokenResponse.Status.Token), 0o600)).To(Succeed())

	return node, tokenFile, apiservertesting.ReleaseNamespace + "/" + name
}

// startRelay starts a relay with the options on a socket in a new folder until the spec ends, and returns its client.
func startRelay(ctx context.Context, opts relay.Options) incidentv1.IncidentServiceV1Client {
	GinkgoHelper()

	opts.Socket = filepath.Join(GinkgoT().TempDir(), "incident-service.sock")
	incidentRelay, err := relay.New(opts)
	Expect(err).NotTo(HaveOccurred())

	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan error, 1)

	go func() { done <- incidentRelay.Start(runCtx) }()

	DeferCleanup(func() {
		stop()
		Eventually(done).Should(Receive(BeNil()), "the relay stops with no error")
		Expect(opts.Socket).NotTo(BeAnExistingFile(), "the stop removes the socket file")
	})

	Eventually(func() (os.FileMode, error) {
		info, err := os.Stat(opts.Socket)
		if err != nil {
			return 0, err
		}

		return info.Mode().Perm(), nil
	}).Should(Equal(os.FileMode(0o666)), "each user of the node can use the socket")

	conn, err := grpc.NewClient("unix://"+opts.Socket, grpc.WithTransportCredentials(insecure.NewCredentials()))
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close)

	return incidentv1.NewIncidentServiceV1Client(conn)
}

// report sends the incidents to the relay in one call, with the node in the metadata unless it is empty.
func report(
	ctx context.Context,
	relayClient incidentv1.IncidentServiceV1Client,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	if nodeName != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, incidentv1.NodeMetadataKey, nodeName)
	}

	_, err := relayClient.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents})

	return err
}

// nodeFailure is a critical failure of the node with a reboot, as a check reports it.
func nodeFailure(nodeName string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: nodeName},
		}},
		Reason:            reason,
		Status:            incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}},
	}
}

// reportsOf returns the IncidentReports of the node.
func reportsOf(ctx context.Context, nodeName string) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	list := &incidentv1alpha1.IncidentReportList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var reports []incidentv1alpha1.IncidentReport

	for _, incidentReport := range list.Items {
		if incidentReport.Spec.Node == nodeName {
			reports = append(reports, incidentReport)
		}
	}

	return reports
}

// expectNoIncident checks that the API server has no Incident of the node.
func expectNoIncident(ctx context.Context, nodeName string) {
	GinkgoHelper()

	err := env.Client.Get(ctx, client.ObjectKey{Name: nodeName}, &incidentv1alpha1.Incident{})
	Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

// closedAddress returns an address of 127.0.0.1 with no listener.
func closedAddress() string {
	GinkgoHelper()

	listener, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	Expect(listener.Close()).To(Succeed())

	return listener.Addr().String()
}

// The incident relay of the node-agent, with the token of a pod of an account of the release on its node.
var _ = Describe("The incident relay of the node-agent", func() {
	It("relays a CRITICAL incident of its node as INFO, with the agent of the node-agent: the apiserver keeps its "+
		"report, and writes no impact",
		func(ctx SpecContext) {
			node, token, agent := nodeAgent(ctx, apiservertesting.ReporterInfoRole)
			relayClient := startRelay(ctx, relay.Options{
				NodeName:  node.Name,
				Address:   server.GRPCAddress,
				CAFile:    caFile,
				TokenFile: token,
				InfoOnly:  true,
			})

			Expect(report(ctx, relayClient, node.Name, nodeFailure(node.Name))).To(Succeed())

			Expect(reportsOf(ctx, node.Name)).To(ConsistOf(And(
				HaveField("Spec.Agent", agent),
				HaveField("Spec.Reason", reason),
				HaveField("Spec.Status", incidentv1alpha1.ReportStatusInfo),
			)))
			expectNoIncident(ctx, node.Name)
		})

	It("relays the status as it is with the INFO override off: the apiserver writes the impact with the agent of the "+
		"node-agent",
		func(ctx SpecContext) {
			node, token, agent := nodeAgent(ctx, apiservertesting.ReporterAllRole)
			relayClient := startRelay(ctx, relay.Options{
				NodeName:  node.Name,
				Address:   server.GRPCAddress,
				CAFile:    caFile,
				TokenFile: token,
			})

			Expect(report(ctx, relayClient, "", nodeFailure(node.Name))).To(Succeed())

			incident := &incidentv1alpha1.Incident{}
			Expect(env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, incident)).To(Succeed())

			var impacts []incidentv1alpha1.Impact
			for _, entry := range incident.Spec.Incidents {
				impacts = append(impacts, entry.Impact...)
			}

			Expect(impacts).To(ConsistOf(And(
				HaveField("Agent", agent),
				HaveField("Reason", reason),
				HaveField("Resolved", false),
			)))
		})

	It("refuses with PermissionDenied a call whose metadata names another node, and relays nothing",
		func(ctx SpecContext) {
			node, token, _ := nodeAgent(ctx, apiservertesting.ReporterAllRole)
			other := "other-" + utilrand.String(6)
			relayClient := startRelay(ctx, relay.Options{
				NodeName:  node.Name,
				Address:   server.GRPCAddress,
				CAFile:    caFile,
				TokenFile: token,
			})

			err := report(ctx, relayClient, other, nodeFailure(other))
			Expect(status.Code(err)).To(Equal(codes.PermissionDenied), "%v", err)
			Expect(status.Convert(err).Message()).To(Equal(fmt.Sprintf(
				"the relay of the node %q reports only for its node, not for %q",
				node.Name,
				other,
			)))

			for _, name := range []string{node.Name, other} {
				Expect(reportsOf(ctx, name)).To(BeEmpty(), name)
				expectNoIncident(ctx, name)
			}
		})

	DescribeTable("gives the caller the code of the error of the apiserver, in a message of the relay",
		func(ctx SpecContext, role string, address func() string, infoOnly bool, code codes.Code, message string) {
			node, token, _ := nodeAgent(ctx, role)
			relayClient := startRelay(ctx, relay.Options{
				NodeName:  node.Name,
				Address:   address(),
				CAFile:    caFile,
				TokenFile: token,
				InfoOnly:  infoOnly,
			})

			err := report(ctx, relayClient, "", nodeFailure(node.Name))
			Expect(status.Code(err)).To(Equal(code), "%v", err)
			Expect(status.Convert(err).Message()).To(And(
				HavePrefix("failed to relay the call to the apiserver: "),
				ContainSubstring(message),
			))
			expectNoIncident(ctx, node.Name)
		},
		Entry(
			"Unavailable when the apiserver does not answer",
			apiservertesting.ReporterInfoRole,
			closedAddress,
			true,
			codes.Unavailable,
			"connection refused",
		),
		Entry(
			"PermissionDenied with the INFO override off, when the node-agent has only reporter-incidents-info",
			apiservertesting.ReporterInfoRole,
			func() string { return server.GRPCAddress },
			false,
			codes.PermissionDenied,
			"the Role of the caller allows only INFO incidents",
		),
	)
})
