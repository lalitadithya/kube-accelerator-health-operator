package app_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	certutil "k8s.io/client-go/util/cert"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcvalidation"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// servedCertificate returns the certificate that the address serves, after a TLS handshake with h2 and the CA.
func servedCertificate(ctx context.Context, address string, ca []byte) *x509.Certificate {
	GinkgoHelper()

	roots := x509.NewCertPool()
	Expect(roots.AppendCertsFromPEM(ca)).To(BeTrue())

	dialer := &tls.Dialer{
		Config: &tls.Config{
			RootCAs:    roots,
			NextProtos: []string{"h2"},
			MinVersion: tls.VersionTLS12,
		},
	}

	var certificate *x509.Certificate

	handshake := func() error {
		conn, err := dialer.DialContext(ctx, "tcp", address)
		if err != nil {
			return err
		}
		defer conn.Close()

		tlsConn, ok := conn.(*tls.Conn)
		Expect(ok).To(BeTrue())

		certificate = tlsConn.ConnectionState().PeerCertificates[0]

		return nil
	}

	Eventually(ctx, handshake).
		WithTimeout(eventuallyTimeout).
		WithPolling(pollingInterval).
		Should(Succeed())

	return certificate
}

// podToken returns the token of a new pod on node for a new service account of the namespace default, and the account.
func podToken(ctx context.Context, node *corev1.Node) (bearer, string) {
	GinkgoHelper()

	name := "health-check-" + utilrand.String(6)
	account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{
			NodeName:           node.Name,
			ServiceAccountName: name,
			Containers:         []corev1.Container{{Name: "health-check", Image: "health-check"}},
		},
	}

	for _, object := range []client.Object{account, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	issued, err := env.Clientset.CoreV1().
		ServiceAccounts(metav1.NamespaceDefault).
		CreateToken(ctx, name, podTokenRequest(pod), metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(issued.Status.Token), name
}

// callerToken returns the token and the agent of a new account with the Role, with its pod on node or with no pod.
func callerToken(ctx context.Context, role string, node *corev1.Node) (bearer, string) {
	GinkgoHelper()

	var token bearer

	account := "health-check-" + utilrand.String(6)
	if node == nil {
		token = accountToken(ctx, account, apiserveroptions.DefaultTokenAudience)
	} else {
		token, account = podToken(ctx, node)
	}

	if role != "" {
		bindRole(ctx, account, role)
	}

	return token, metav1.NamespaceDefault + "/" + account
}

// createsOf returns the number of the creates of the resource that the API server of envtest served.
func createsOf(ctx context.Context, resource string) float64 {
	GinkgoHelper()

	raw, err := env.Clientset.CoreV1().
		RESTClient().
		Get().
		AbsPath("/metrics").
		DoRaw(ctx)
	Expect(err).NotTo(HaveOccurred())

	for line := range strings.SplitSeq(string(raw), "\n") {
		bodySizeCount := strings.HasPrefix(line, "apiserver_request_body_size_bytes_count{")
		resourceCreate := strings.Contains(line, `resource="`+resource+`"`) && strings.Contains(line, `verb="create"`)

		if bodySizeCount && resourceCreate {
			fields := strings.Fields(line)

			value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
			Expect(err).NotTo(HaveOccurred())

			return value
		}
	}

	return 0
}

// The calls of the specs of the authorization, by the node that they name.
const (
	// ownNodeCall names the node of the token: no node in the metadata, and an impact of that node.
	ownNodeCall = iota
	// namedOwnNodeCall names the node of the token in the metadata and in the impact.
	namedOwnNodeCall
	// otherNodeCall names another node in the metadata and in the impact.
	otherNodeCall
)

// editorRules are the rules of the built-in ClusterRole edit that a report with a pod token needs.
var editorRules = []rbacv1.PolicyRule{
	{
		APIGroups: []string{""},
		Resources: []string{"pods", "serviceaccounts"},
		Verbs:     []string{"create", "get"},
	},
	{
		APIGroups: []string{""},
		Resources: []string{"serviceaccounts/token"},
		Verbs:     []string{"create"},
	},
}

// editorClientset adds a user of envtest with editorRules in the namespace default, and returns its clientset.
func editorClientset(ctx context.Context) kubernetes.Interface {
	GinkgoHelper()

	name := "tenant-editor-" + utilrand.String(6)
	user, err := env.AddUser(name)
	Expect(err).NotTo(HaveOccurred())

	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Rules:      editorRules,
	}
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "Role",
			Name:     name,
		},
		Subjects: []rbacv1.Subject{{
			Kind:     rbacv1.UserKind,
			APIGroup: rbacv1.GroupName,
			Name:     name,
		}},
	}

	for _, object := range []client.Object{role, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	clientset, err := kubernetes.NewForConfig(user.Config())
	Expect(err).NotTo(HaveOccurred())

	return clientset
}

// haveCode succeeds for a gRPC error with the code.
func haveCode(code codes.Code) OmegaMatcher {
	return WithTransform(status.Code, Equal(code))
}

// expectNoIncident checks that the API server of envtest has no Incident of the node.
func expectNoIncident(ctx context.Context, nodeName string) {
	GinkgoHelper()

	err := env.Client.Get(ctx, client.ObjectKey{Name: nodeName}, &incidentv1alpha1.Incident{})
	Expect(apierrors.IsNotFound(err)).To(BeTrue())
}

// expectNoReports checks that the API server of envtest has no IncidentReport of the node.
func expectNoReports(ctx context.Context, nodeName string) {
	GinkgoHelper()

	list := &incidentv1alpha1.IncidentReportList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())
	Expect(list.Items).NotTo(ContainElement(HaveField("Spec.Node", nodeName)))
}

// openImpacts returns the open impacts of the Incident of the node in envtest.
func openImpacts(ctx context.Context, nodeName string) []incidentv1alpha1.Impact {
	GinkgoHelper()

	incident := &incidentv1alpha1.Incident{}
	Expect(env.Client.Get(ctx, client.ObjectKey{Name: nodeName}, incident)).To(Succeed())

	var impacts []incidentv1alpha1.Impact

	for _, entry := range incident.Spec.Incidents {
		for _, impact := range entry.Impact {
			if !impact.Resolved {
				impacts = append(impacts, impact)
			}
		}
	}

	return impacts
}

// agentImpact succeeds for an impact of the agent with the reason.
func agentImpact(agent, reason string) OmegaMatcher {
	return And(HaveField("Agent", agent), HaveField("Reason", reason))
}

// withReason returns the incident with another reason.
func withReason(incident *incidentv1.Incident, reason string) *incidentv1.Incident {
	incident.Reason = reason

	return incident
}

// gpuFailure is a critical failure of the GPU with the ID and the reason, which a reset of the GPU remediates.
func gpuFailure(reason, id string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_DEVICE,
			ComponentKind: "gpu",
			Identifier:    &incidentv1.Impact_Id{Id: id},
		}},
		Reason: reason,
		Status: incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{{
			Scope:           incidentv1.ScopeType_DEVICE,
			SuggestedAction: "COMPONENT_RESET",
		}},
	}
}

// deviceIDs are device IDs of each form that the checks of the IDs allow: GPU UUIDs, MIG IDs and PCI addresses.
var deviceIDs = []string{
	"GPU-0c7e5c2a-6c9e-4c3b-9b2f-8e7d6c5b4a39",
	"GPU-5f8a1d6e-2b3c-4d7e-8f9a-0b1c2d3e4f5a",
	"GPU-9e8d7c6b-5a4f-4e3d-2c1b-0a9f8e7d6c5b",
	"MIG-GPU-0c7e5c2a-6c9e-4c3b-9b2f-8e7d6c5b4a39/1/0",
	"MIG-GPU-0c7e5c2a-6c9e-4c3b-9b2f-8e7d6c5b4a39/2/0",
	"MIG-4a3b2c1d-0e9f-4a8b-8c7d-6e5f4a3b2c1d",
	"0000:3b:00.0",
	"00000000:86:00.0",
	"0000:af:00.1",
	"gpu_7.example",
}

// infoIncident returns an INFO incident with the reason and an impact on each device of the IDs.
func infoIncident(reason string, ids []string) *incidentv1.Incident {
	incident := &incidentv1.Incident{Reason: reason, Status: incidentv1.IncidentStatus_INFO}

	for _, id := range ids {
		impact := &incidentv1.Impact{
			Scope:         incidentv1.ScopeType_DEVICE,
			ComponentKind: "gpu",
			Identifier:    &incidentv1.Impact_Id{Id: id},
		}
		incident.Impact = append(incident.Impact, impact)
	}

	return incident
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

		grpcCertificate := servedCertificate(ctx, full.server.GRPCAddress, full.server.CA)
		secureCertificate := servedCertificate(ctx, secure.Host, full.server.CA)
		Expect(grpcCertificate.Raw).To(Equal(secureCertificate.Raw))
	})

	It("keeps the headers of a call within --grpc-max-header-list-bytes: a client does not send larger headers",
		func(ctx SpecContext) {
			node := newNode(ctx)
			largeHeaders := metadata.AppendToOutgoingContext(ctx, "x-large", strings.Repeat("x", 20000))

			err := full.reportOnce(largeHeaders, full.agentToken, node.Name, nodeFailure(node.Name))
			Expect(err).To(MatchError(ContainSubstring("header list size")), "the limit of the server is 16384 bytes")
			expectNoIncident(ctx, node.Name)
		})

	It("refuses a call with no token, or with a token that is not a compact JWS of at most 8192 bytes, with "+
		"Unauthenticated before any TokenReview, and a token for another audience after its TokenReview",
		func(ctx SpecContext) {
			node := newNode(ctx)
			before := createsOf(ctx, "tokenreviews")

			for kind, token := range map[string]bearer{
				"no token":            "",
				"one part":            "not-a-token",
				"two parts":           "eyJh.eyJz",
				"four parts":          "eyJh.eyJz.c2ln.c2ln",
				"a plus sign":         "eyJh.ey+z.c2ln",
				"an empty part":       "eyJh..c2ln",
				"more than the limit": bearer("eyJh.eyJz." + strings.Repeat("c", grpcauth.MaxTokenLength)),
			} {
				Expect(full.reportAs(ctx, token, node.Name, nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated), kind)
			}

			Expect(createsOf(ctx, "tokenreviews")).To(Equal(before), "a malformed token costs no TokenReview")

			otherAudience := accountToken(ctx, agentAccount, "another-service")
			Expect(full.reportAs(ctx, otherAudience, node.Name, nodeFailure(node.Name))).To(haveCode(codes.Unauthenticated))
			Expect(createsOf(ctx, "tokenreviews")).To(BeNumerically(">", before))
			expectNoIncident(ctx, node.Name)
		},
	)

	DescribeTable("decides each call by the Role of its account in the namespace of the release, and writes only an "+
		"allowed call, as the agent of the account",
		func(ctx SpecContext, role string, podOnNode bool, call int, state incidentv1.IncidentStatus, code codes.Code) {
			own := newNode(ctx)
			other := newNode(ctx)

			tokenNode := own
			if !podOnNode {
				tokenNode = nil
			}

			token, agent := callerToken(ctx, role, tokenNode)

			nodeName := own.Name
			metadataNode := ""

			switch call {
			case namedOwnNodeCall:
				metadataNode = own.Name
			case otherNodeCall:
				nodeName = other.Name
				metadataNode = other.Name
			}

			incident := nodeFailure(nodeName)
			incident.Status = state

			err := full.reportAs(ctx, token, metadataNode, incident)
			Expect(status.Code(err)).To(Equal(code), "%v", err)

			if code == codes.OK && state != incidentv1.IncidentStatus_INFO {
				Expect(openImpacts(ctx, nodeName)).To(ConsistOf(agentImpact(agent, incident.GetReason())))
			} else {
				expectNoIncident(ctx, nodeName)
			}
		},
		Entry(
			"the node of its token with reporter-incidents-info: an INFO incident",
			apiservertesting.ReporterInfoRole,
			true,
			ownNodeCall,
			incidentv1.IncidentStatus_INFO,
			codes.OK,
		),
		Entry(
			"the node of its token with reporter-incidents-info: PermissionDenied for a CRITICAL incident",
			apiservertesting.ReporterInfoRole,
			true,
			ownNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.PermissionDenied,
		),
		Entry(
			"the node of its token with reporter-incidents-all",
			apiservertesting.ReporterAllRole,
			true,
			ownNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.OK,
		),
		Entry(
			"the node of its token with admin-incidents-all and no node in the metadata: InvalidArgument",
			apiservertesting.AdminAllRole,
			true,
			ownNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.InvalidArgument,
		),
		Entry(
			"the node of its token in the metadata with admin-incidents-all",
			apiservertesting.AdminAllRole,
			true,
			namedOwnNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.OK,
		),
		Entry(
			"another node with reporter-incidents-all: PermissionDenied",
			apiservertesting.ReporterAllRole,
			true,
			otherNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.PermissionDenied,
		),
		Entry(
			"another node with admin-incidents-all",
			apiservertesting.AdminAllRole,
			true,
			otherNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.OK,
		),
		Entry(
			"a token with no pod, also with admin-incidents-all: PermissionDenied",
			apiservertesting.AdminAllRole,
			false,
			otherNodeCall,
			incidentv1.IncidentStatus_CRITICAL,
			codes.PermissionDenied,
		),
	)

	It("refuses with PermissionDenied the pod token of an account with no Role: an editor of a namespace cannot "+
		"report for the node that it writes in a pod",
		func(ctx SpecContext) {
			victim := newNode(ctx)
			editor := editorClientset(ctx)

			name := "tenant-" + utilrand.String(6)
			account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name}}
			_, err := editor.CoreV1().
				ServiceAccounts(metav1.NamespaceDefault).
				Create(ctx, account, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			victimPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: name},
				Spec: corev1.PodSpec{
					NodeName:           victim.Name,
					ServiceAccountName: name,
					Containers:         []corev1.Container{{Name: "never-runs", Image: "busybox"}},
				},
			}
			pod, err := editor.CoreV1().
				Pods(metav1.NamespaceDefault).
				Create(ctx, victimPod, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(func(ctx SpecContext) {
				Expect(client.IgnoreNotFound(env.Client.Delete(ctx, pod))).To(Succeed())
			})

			issued, err := editor.CoreV1().
				ServiceAccounts(metav1.NamespaceDefault).
				CreateToken(ctx, name, podTokenRequest(pod), metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			err = full.reportAs(ctx, bearer(issued.Status.Token), "", nodeFailure(victim.Name))
			Expect(err).To(haveCode(codes.PermissionDenied))
			Expect(status.Convert(err).Message()).To(ContainSubstring("may not report"))
			expectNoIncident(ctx, victim.Name)
		},
	)

	It("refuses a critical or warning incident with no action with InvalidArgument, and accepts it as INFO or "+
		"RESOLVED, also in a call with two open incidents of one reason on two GPUs and a dry run",
		func(ctx SpecContext) {
			node := newNode(ctx)
			noAction := nodeFailure(node.Name)
			noAction.RemediationLadder = nil

			err := full.report(ctx, node.Name, noAction)
			Expect(err).To(haveCode(codes.InvalidArgument))
			Expect(status.Convert(err).Message()).To(ContainSubstring(
				"a CRITICAL or WARNING incident needs a recovery step with an action",
			))

			noAction.Status = incidentv1.IncidentStatus_WARNING
			noAction.RemediationLadder = []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE}}
			Expect(full.report(ctx, node.Name, noAction)).To(haveCode(codes.InvalidArgument))
			expectNoIncident(ctx, node.Name)

			noAction.RemediationLadder = nil
			noAction.Status = incidentv1.IncidentStatus_INFO
			Expect(full.report(ctx, node.Name, noAction)).To(Succeed())

			degraded := gpuFailure("GpuXidError", "GPU-1")
			degraded.Status = incidentv1.IncidentStatus_WARNING
			dryRun := gpuFailure("GpuEccError", "GPU-2")
			dryRun.DryRun = true
			noAction.Status = incidentv1.IncidentStatus_RESOLVED
			Expect(full.report(ctx, node.Name, noAction, gpuFailure("GpuXidError", "GPU-0"), degraded, dryRun)).To(Succeed())
		},
	)

	It("refuses with InvalidArgument a call with more than 10 incidents before the checks of each incident, and "+
		"accepts a call of 10 incidents of 10 impacts each, with GPU UUIDs, MIG IDs and PCI addresses",
		func(ctx SpecContext) {
			node := newNode(ctx)

			var call []*incidentv1.Incident
			for i := range grpcvalidation.MaxIncidents + 1 {
				call = append(call, infoIncident(fmt.Sprintf("GpuTemperature%d", i), deviceIDs[:1]))
			}

			call[0].Reason = "not-pascal-case"

			err := full.report(ctx, node.Name, call...)
			Expect(err).To(haveCode(codes.InvalidArgument))
			Expect(status.Convert(err).Message()).To(Equal(fmt.Sprintf(
				"the call has %d incidents, and a call can have at most %d",
				grpcvalidation.MaxIncidents+1,
				grpcvalidation.MaxIncidents,
			)))
			expectNoReports(ctx, node.Name)

			call = nil
			for i := range grpcvalidation.MaxIncidents {
				call = append(call, infoIncident(fmt.Sprintf("GpuTemperature%d", i), deviceIDs[:grpcvalidation.MaxImpacts]))
			}

			Expect(full.report(ctx, node.Name, call...)).To(Succeed())

			for _, incident := range call {
				Expect(reportsOf(ctx, env.Client, node.Name, incident)).To(HaveLen(1), incident.GetReason())
			}
		},
	)

	DescribeTable("refuses a call with one bad incident with the code of the refusal and the reason of the bad "+
		"incident, and writes no Incident and no IncidentReport of the call",
		func(ctx SpecContext, bad func(nodeName string) *incidentv1.Incident, code codes.Code, message string) {
			node := newNode(ctx)
			incident := bad(node.Name)

			err := full.report(ctx, node.Name, nodeFailure(node.Name), incident)
			Expect(err).To(haveCode(code))
			Expect(status.Convert(err).Message()).To(And(
				HavePrefix(fmt.Sprintf("incident %q: ", incident.GetReason())),
				ContainSubstring(message),
			))
			expectNoIncident(ctx, node.Name)
			expectNoReports(ctx, node.Name)
		},
		Entry(
			"a reason that is not PascalCase",
			func(string) *incidentv1.Incident {
				return gpuFailure("gpuXidError", "GPU-1")
			},
			codes.InvalidArgument,
			"spec.reason",
		),
		Entry(
			"a measurement of a type that the apiserver does not know",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Measurements = map[string]*anypb.Any{
					"temperature": {
						TypeUrl: "type.googleapis.com/example.GpuTemperature",
						Value:   []byte{0x08, 0x57},
					},
				}

				return incident
			},
			codes.InvalidArgument,
			`measurement "temperature"`,
		),
		Entry(
			"no impact",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Impact = nil

				return incident
			},
			codes.InvalidArgument,
			"the incident has no impact",
		),
		Entry(
			"a NODE impact of another node",
			func(string) *incidentv1.Incident {
				return withReason(nodeFailure("another-node"), "NicLinkDown")
			},
			codes.InvalidArgument,
			`an impact with the scope NODE names the node`,
		),
		Entry(
			"a NODE impact of another kind",
			func(nodeName string) *incidentv1.Incident {
				incident := withReason(nodeFailure(nodeName), "NicLinkDown")
				incident.Impact[0].ComponentKind = "host"

				return incident
			},
			codes.InvalidArgument,
			`has the component kind node, not "host"`,
		),
		Entry(
			"a DEVICE impact with no ID and no name",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Impact[0].Identifier = nil

				return incident
			},
			codes.InvalidArgument,
			"the impact of the gpu names no device",
		),
		Entry(
			"a device ID with a space",
			func(string) *incidentv1.Incident {
				return gpuFailure("GpuXidError", "GPU-1 GPU-2")
			},
			codes.InvalidArgument,
			"the ID or the name of the gpu has a character that is not a letter, a digit",
		),
		Entry(
			"a device ID with a semicolon",
			func(string) *incidentv1.Incident {
				return gpuFailure("GpuXidError", "GPU-1;reboot")
			},
			codes.InvalidArgument,
			"the ID or the name of the gpu has a character that is not a letter, a digit",
		),
		Entry(
			"a device ID with two dots in a row, the parent folder of a path",
			func(string) *incidentv1.Incident {
				return gpuFailure("GpuXidError", "../../GPU-1")
			},
			codes.InvalidArgument,
			`the ID or the name of the gpu has "..", which a path reads as the parent folder`,
		),
		Entry(
			"a device name with a quote",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Impact[0].Identifier = &incidentv1.Impact_Name{Name: `gpu-1"`}

				return incident
			},
			codes.InvalidArgument,
			"the ID or the name of the gpu has a character that is not a letter, a digit",
		),
		Entry(
			"an incident with more than 10 impacts",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-0")
				for _, id := range deviceIDs[:grpcvalidation.MaxImpacts] {
					incident.Impact = append(incident.Impact, gpuFailure("GpuXidError", id).Impact...)
				}

				return incident
			},
			codes.InvalidArgument,
			"the incident has 11 impacts, and an incident can have at most 10",
		),
		Entry(
			"seventeen validation tests with no name, which the apiserver counts before the conversion",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.ValidationTests = make([]string, incidentvalidation.MaxTests+1)

				return incident
			},
			codes.InvalidArgument,
			"the incident has 17 validation tests, and an incident can have at most 16",
		),
		Entry(
			"seventeen recovery steps",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				for range incidentvalidation.MaxSteps {
					incident.RemediationLadder = append(incident.RemediationLadder, incident.RemediationLadder[0])
				}

				return incident
			},
			codes.InvalidArgument,
			"the incident has 17 recovery steps, and an incident can have at most 16",
		),
		Entry(
			"thirty-three measurements",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Measurements = map[string]*anypb.Any{}

				for i := range incidentvalidation.MaxMeasurements + 1 {
					value, err := anypb.New(wrapperspb.Int64(int64(i)))
					Expect(err).NotTo(HaveOccurred())

					incident.Measurements[fmt.Sprintf("m%d", i)] = value
				}

				return incident
			},
			codes.InvalidArgument,
			"the incident has 33 measurements, and an incident can have at most 32",
		),
		Entry(
			"a measurement whose encoded value is over its limit, which the apiserver does not convert",
			func(string) *incidentv1.Incident {
				value, err := anypb.New(wrapperspb.String(strings.Repeat("x", grpcvalidation.MaxEncodedMeasurementBytes)))
				Expect(err).NotTo(HaveOccurred())

				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Measurements = map[string]*anypb.Any{"log": value}

				return incident
			},
			codes.InvalidArgument,
			`the measurement "log" has`,
		),
		Entry(
			"a key of a measurement over 64 bytes",
			func(string) *incidentv1.Incident {
				value, err := anypb.New(wrapperspb.Int64(48))
				Expect(err).NotTo(HaveOccurred())

				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Measurements = map[string]*anypb.Any{strings.Repeat("k", incidentvalidation.MaxTokenLength+1): value}

				return incident
			},
			codes.InvalidArgument,
			"the key of a measurement has 65 bytes, and a key can have at most 64",
		),
		Entry(
			"an entity twice in an incident",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.Impact = append(incident.Impact, gpuFailure("GpuXidError", "GPU-1").Impact...)

				return incident
			},
			codes.InvalidArgument,
			"names gpu GPU-1 twice",
		),
		Entry(
			"one reason twice with one status",
			func(string) *incidentv1.Incident {
				return gpuFailure("DeviceFellOffBus", "GPU-1")
			},
			codes.InvalidArgument,
			"has a second incident with the status CRITICAL",
		),
		Entry(
			"a node group as the scope of an impact, which is not implemented",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("RackPowerLost", "GPU-1")
				incident.Impact = []*incidentv1.Impact{{
					Scope:         incidentv1.ScopeType_NODE_GROUP,
					ComponentKind: "rack",
					Identifier:    &incidentv1.Impact_Label{Label: "rack=rack-10"},
				}}

				return incident
			},
			codes.Unimplemented,
			"node groups are not implemented",
		),
		Entry(
			"a dry run with no impact: the checks also apply to an incident that the service does not process",
			func(string) *incidentv1.Incident {
				incident := gpuFailure("GpuXidError", "GPU-1")
				incident.DryRun = true
				incident.Impact = nil

				return incident
			},
			codes.InvalidArgument,
			"the incident has no impact",
		),
	)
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
			Expect(openImpacts(ctx, node.Name)).To(ConsistOf(
				agentImpact(agent, "DeviceFellOffBus"),
				agentImpact(agent, "GpuXidError"),
			))
		},
	)

	It("counts the requests of each node that the agent with admin-incidents-all names on their own: after two "+
		"requests for each of two nodes, a third request for one of them gets ResourceExhausted",
		func(ctx SpecContext) {
			busy := newNode(ctx)
			idle := newNode(ctx)

			for _, node := range []*corev1.Node{busy, busy, idle, idle} {
				Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed(), node.Name)
			}

			Expect(full.report(ctx, busy.Name, nodeFailure(busy.Name))).To(haveCode(codes.ResourceExhausted))
		},
	)

	It("refuses the fifth INFO request of a node in a minute, and keeps the requests of the main tier of the node, "+
		"also for a call with an INFO and a CRITICAL incident",
		func(ctx SpecContext) {
			node := newNode(ctx)
			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO

			for range 4 {
				Expect(full.report(ctx, node.Name, info)).To(Succeed())
			}

			Expect(full.report(ctx, node.Name, info)).To(haveCode(codes.ResourceExhausted))
			Expect(full.report(ctx, node.Name, withReason(info, "GpuTemperatureHigh"), nodeFailure(node.Name))).To(Succeed())
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
			Expect(openImpacts(ctx, node.Name)).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))
		},
	)

	It("uses no request of a node for a request that fails the authentication, the authorization or the validation",
		func(ctx SpecContext) {
			own := newNode(ctx)
			other := newNode(ctx)
			token, _ := callerToken(ctx, apiservertesting.ReporterAllRole, own)
			noAction := nodeFailure(own.Name)
			noAction.RemediationLadder = nil

			for range 3 {
				Expect(full.reportAs(ctx, "", own.Name, nodeFailure(own.Name))).To(haveCode(codes.Unauthenticated))
				Expect(full.reportAs(ctx, token, other.Name, nodeFailure(other.Name))).To(haveCode(codes.PermissionDenied))
				Expect(full.reportAs(ctx, token, "", noAction)).To(haveCode(codes.InvalidArgument))
			}

			Expect(full.reportAs(ctx, token, "", nodeFailure(own.Name))).To(Succeed())
			Expect(full.reportAs(ctx, token, "", withReason(nodeFailure(own.Name), "GpuXidError"))).To(Succeed())
			Expect(full.reportAs(ctx, token, "", withReason(nodeFailure(own.Name), "NvLinkDown"))).
				To(haveCode(codes.ResourceExhausted))
		},
	)
})

// A whole apiserver with only the secondary limit of the design: 2 state changes of each impact in 5 minutes.
var _ = Describe("The secondary rate limits of the incident gRPC API of the apiserver", Ordered, func() {
	var full *fullServer

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{}, "--grpc-secondary-rate-limit-enabled=true")
	})

	It("refuses the third state change of an impact in 5 minutes with ResourceExhausted, and writes nothing of it; "+
		"a resend that changes nothing does not count",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)
			recovered := nodeFailure(node.Name)
			recovered.Status = incidentv1.IncidentStatus_RESOLVED

			for _, incident := range []*incidentv1.Incident{failure, failure, failure, recovered} {
				Expect(full.report(ctx, node.Name, incident)).To(Succeed())
			}

			Expect(full.report(ctx, node.Name, failure)).To(haveCode(codes.ResourceExhausted))
			Expect(openImpacts(ctx, node.Name)).To(BeEmpty())
		},
	)

	It("takes no state change from the other impacts of a refused call, and none for an INFO or a dry run",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)
			recovered := nodeFailure(node.Name)
			recovered.Status = incidentv1.IncidentStatus_RESOLVED

			gpu := gpuFailure("GpuFellOffBus", "GPU-0")
			gpu.RemediationLadder = []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}}
			gpuRecovered := gpuFailure("GpuFellOffBus", "GPU-0")
			gpuRecovered.Status = incidentv1.IncidentStatus_RESOLVED
			gpuRecovered.RemediationLadder = nil

			Expect(full.report(ctx, node.Name, failure)).To(Succeed())
			Expect(full.report(ctx, node.Name, recovered)).To(Succeed())
			Expect(full.report(ctx, node.Name, failure, gpu)).To(haveCode(codes.ResourceExhausted))

			info := nodeFailure(node.Name)
			info.Status = incidentv1.IncidentStatus_INFO
			dryRun := nodeFailure(node.Name)
			dryRun.DryRun = true

			for _, incident := range []*incidentv1.Incident{info, dryRun, gpu, gpuRecovered} {
				Expect(full.report(ctx, node.Name, incident)).To(Succeed())
			}

			Expect(openImpacts(ctx, node.Name)).To(BeEmpty())
		},
	)
})

// A whole apiserver with a folder of its own for its certificate, so that the spec can change the files.
var _ = Describe("The certificate of the apiserver", Ordered, func() {
	var (
		full *fullServer
		dir  string
	)

	BeforeAll(func(ctx SpecContext) {
		dir = GinkgoT().TempDir()
		full = startFullServerIn(ctx, dir, apiservertesting.Options{})
	})

	It("serves a new certificate on its gRPC port, as on its secure port, after a change of its files, and a call "+
		"with the new CA succeeds",
		func(ctx SpecContext) {
			certificate, key, err := certutil.GenerateSelfSignedCertKey("localhost", []net.IP{net.IPv4(127, 0, 0, 1)}, nil)
			Expect(err).NotTo(HaveOccurred())

			Expect(os.WriteFile(filepath.Join(dir, "apiserver.key"), key, 0o600)).To(Succeed())
			Expect(os.WriteFile(filepath.Join(dir, "apiserver.crt"), certificate, 0o600)).To(Succeed())

			leaf, _ := pem.Decode(certificate)
			Expect(leaf).NotTo(BeNil())

			secure, err := url.Parse(full.server.URL)
			Expect(err).NotTo(HaveOccurred())

			Expect(servedCertificate(ctx, full.server.GRPCAddress, certificate).Raw).To(Equal(leaf.Bytes))
			Expect(servedCertificate(ctx, secure.Host, certificate).Raw).To(Equal(leaf.Bytes))

			rotated := &fullServer{
				server:     full.server,
				incidents:  incidentsClientOf(full.server.GRPCAddress, certificate),
				agentToken: full.agentToken,
			}
			node := newNode(ctx)
			Expect(rotated.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
			Expect(openImpacts(ctx, node.Name)).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))
		},
	)
})
