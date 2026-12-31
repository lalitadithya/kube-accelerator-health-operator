package app_test

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/registry/incidentreport"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// The service accounts of the namespace default with the Role admin-incidents-all, and their agents.
const (
	// agentAccount is the service account of the token of each fullServer.
	agentAccount = "incident-reporter"
	// agent is the agent of the calls of agentAccount: its namespace/name.
	agent = metav1.NamespaceDefault + "/" + agentAccount
	// secondAccount is a second service account with admin-incidents-all, for the specs of two agents of one node.
	secondAccount = "second-reporter"
	// secondAgent is the agent of the calls of secondAccount.
	secondAgent = metav1.NamespaceDefault + "/" + secondAccount
)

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

// accountToken returns a token of the account in the namespace default for the audience, with no pod and no node.
func accountToken(ctx context.Context, account, audience string) bearer {
	GinkgoHelper()

	serviceAccount := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: account, Namespace: metav1.NamespaceDefault},
	}
	Expect(client.IgnoreAlreadyExists(env.Client.Create(ctx, serviceAccount))).To(Succeed())

	tokenRequest := &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{Audiences: []string{audience}},
	}

	issued, err := env.Clientset.CoreV1().
		ServiceAccounts(metav1.NamespaceDefault).
		CreateToken(ctx, account, tokenRequest, metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(issued.Status.Token)
}

// bindRole binds the Role to the account of the namespace default until the spec or the suite ends.
func bindRole(ctx context.Context, account, role string) {
	GinkgoHelper()

	binding, err := apiservertesting.BindRole(ctx, env, metav1.NamespaceDefault, account, role)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// tokenOf returns a token of the account for the audience of the apiserver, with its pod on a new Node.
func tokenOf(ctx context.Context, account string) bearer {
	GinkgoHelper()

	serviceAccount := &corev1.ServiceAccount{
		ObjectMeta: metav1.ObjectMeta{Name: account, Namespace: metav1.NamespaceDefault},
	}
	Expect(client.IgnoreAlreadyExists(env.Client.Create(ctx, serviceAccount))).To(Succeed())

	name := account + "-" + utilrand.String(6)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: metav1.NamespaceDefault},
		Spec: corev1.PodSpec{
			NodeName:           name,
			ServiceAccountName: account,
			Containers:         []corev1.Container{{Name: "reporter", Image: "reporter"}},
		},
	}

	for _, object := range []client.Object{node, pod} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	issued, err := env.Clientset.CoreV1().
		ServiceAccounts(metav1.NamespaceDefault).
		CreateToken(ctx, account, podTokenRequest(pod), metav1.CreateOptions{})
	Expect(err).NotTo(HaveOccurred())

	return bearer(issued.Status.Token)
}

// podTokenRequest returns the request of a token for the audience of the apiserver, bound to the pod.
func podTokenRequest(pod *corev1.Pod) *authenticationv1.TokenRequest {
	return &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{
			Audiences: []string{sharedtypes.DefaultTokenAudience},
			BoundObjectRef: &authenticationv1.BoundObjectReference{
				Kind:       "Pod",
				APIVersion: "v1",
				Name:       pod.Name,
				UID:        pod.UID,
			},
		},
	}
}

// fullServer is a whole apiserver with the history on, as its command runs it, with a client of its gRPC API.
type fullServer struct {
	// server is the whole apiserver.
	server *apiservertesting.TestServer
	// incidents reports incidents to its gRPC API, over TLS with the certificate of the apiserver.
	incidents incidentv1.IncidentServiceV1Client
	// agentToken is the token of the caller of report: the token of a scheduled pod of agentAccount.
	agentToken bearer
}

// startFullServer starts a whole apiserver with the history on, the options and the flags, until the container ends.
func startFullServer(ctx context.Context, options apiservertesting.Options, flags ...string) *fullServer {
	GinkgoHelper()

	return startFullServerIn(ctx, certDir, options, flags...)
}

// startFullServerIn starts a whole apiserver as startFullServer does, with the certificate in the folder dir.
func startFullServerIn(ctx context.Context, dir string, options apiservertesting.Options, flags ...string) *fullServer {
	GinkgoHelper()

	options.Full = true
	defaultFlags := []string{
		"--history-enabled",
		"--grpc-primary-rate-limit-enabled=false",
		"--grpc-secondary-rate-limit-enabled=false",
	}

	testServer, err := apiservertesting.StartTestServer(
		ctx,
		serverKubeconfig,
		dir,
		options,
		append(defaultFlags, flags...)...,
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(testServer.Stop)

	return &fullServer{
		server:     testServer,
		incidents:  incidentsClientOf(testServer.GRPCAddress, testServer.CA),
		agentToken: tokenOf(ctx, agentAccount),
	}
}

// incidentsClientOf returns a client of the gRPC API at the address over TLS with the CA, with the dial options.
func incidentsClientOf(address string, ca []byte, options ...grpc.DialOption) incidentv1.IncidentServiceV1Client {
	GinkgoHelper()

	roots := x509.NewCertPool()
	Expect(roots.AppendCertsFromPEM(ca)).To(BeTrue())

	transportCredentials := credentials.NewTLS(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12})

	conn, err := grpc.NewClient(address, append(options, grpc.WithTransportCredentials(transportCredentials))...)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(conn.Close)

	return incidentv1.NewIncidentServiceV1Client(conn)
}

// newNode creates a Node with a new name, and deletes it and its Incident of the CRD after the spec.
func newNode(ctx context.Context) *corev1.Node {
	GinkgoHelper()

	name := "grpc-" + utilrand.String(6)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
	Expect(env.Client.Create(ctx, node)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: name}}

		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, node))).To(Succeed())
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, incident))).To(Succeed())
	})

	return node
}

// nodeFailure is a critical failure of the node, as a health check reports it.
func nodeFailure(nodeName string) *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: []*incidentv1.Impact{{
			Scope:         incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode,
			Identifier:    &incidentv1.Impact_Name{Name: nodeName},
		}},
		Reason:            "DeviceFellOffBus",
		Status:            incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}},
	}
}

// report sends the incidents of the node to the gRPC API of the server in one call, as agentAccount.
func (s *fullServer) report(ctx context.Context, nodeName string, incidents ...*incidentv1.Incident) error {
	return s.reportAs(ctx, s.agentToken, nodeName, incidents...)
}

// nodeCacheWait is the longest time that reportAs sends a call again while the Node cache has no Node of the call.
const nodeCacheWait = 10 * time.Second

// reportOnce sends the incidents in one call with the token and the node in the metadata; an empty value sends none.
func (s *fullServer) reportOnce(
	ctx context.Context,
	token bearer,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	var opts []grpc.CallOption
	if token != "" {
		opts = append(opts, grpc.PerRPCCredentials(token))
	}

	if nodeName != "" {
		ctx = metadata.AppendToOutgoingContext(ctx, incidentv1.NodeMetadataKey, nodeName)
	}

	_, err := s.incidents.Report(ctx, &incidentv1.Incidents{Version: 1, Incidents: incidents}, opts...)

	return err
}

// reportAs sends the call of reportOnce, again as an agent does while the Node cache has no Node of the call.
func (s *fullServer) reportAs(
	ctx context.Context,
	token bearer,
	nodeName string,
	incidents ...*incidentv1.Incident,
) error {
	deadline := time.Now().Add(nodeCacheWait)

	for {
		err := s.reportOnce(ctx, token, nodeName, incidents...)
		if err != nil {
			nodeNotCached := status.Code(err) == codes.Unavailable &&
				strings.Contains(status.Convert(err).Message(), sharederrors.ErrNoNode.Error())
			if !nodeNotCached || time.Now().After(deadline) {
				return err
			}

			time.Sleep(pollingInterval)

			continue
		}

		return nil
	}
}

// cachedUID returns the UID of the Node in the Node cache of the server, or an empty UID when the cache has none.
func (s *fullServer) cachedUID(ctx context.Context, nodeName string) func() types.UID {
	return func() types.UID {
		nodeMetadata := healthcache.NodeMetadata()

		err := s.server.Nodes.Get(ctx, client.ObjectKey{Name: nodeName}, nodeMetadata)
		if err != nil {
			if apierrors.IsNotFound(err) {
				return ""
			}

			Expect(err).NotTo(HaveOccurred())
		}

		return nodeMetadata.UID
	}
}

// entryOf returns the entry of the type in the Incident, and fails the spec when the Incident has no such entry.
func entryOf(
	incident *incidentv1alpha1.Incident,
	entryType incidentv1alpha1.IncidentType,
) incidentv1alpha1.IncidentEntry {
	GinkgoHelper()

	index := slices.IndexFunc(incident.Spec.Incidents, func(entry incidentv1alpha1.IncidentEntry) bool {
		return entry.Type == entryType
	})
	Expect(index).To(BeNumerically(">=", 0), "the Incident %s has no entry %s", incident.Name, entryType)

	return incident.Spec.Incidents[index]
}

// impactsManager returns the field manager of the impacts of the agent on the entity in the entry of the type.
func impactsManager(agent string, entryType incidentv1alpha1.IncidentType, entity string) string {
	sum := sha256.Sum256([]byte(agent + "/" + string(entryType) + "/" + entity))

	return "agent-" + hex.EncodeToString(sum[:])[:16]
}

// expectWritten checks the Incident of the node and a report of the failure of the agent that k8sClient reads.
func expectWritten(ctx context.Context, kubeClient client.Client, node *corev1.Node, failure *incidentv1.Incident) {
	GinkgoHelper()

	expectIncident(ctx, kubeClient, node, failure)
	expectReport(ctx, kubeClient, node, failure)
}

// expectIncident checks the Incident of the node that k8sClient reads: its owner, its entries and its field managers.
func expectIncident(ctx context.Context, kubeClient client.Client, node *corev1.Node, failure *incidentv1.Incident) {
	GinkgoHelper()

	incident := getIncident(ctx, kubeClient, node.Name)
	Expect(incident.Spec.NodeMeta).To(Equal(&incidentv1alpha1.NodeMeta{Name: node.Name, UID: node.UID}))

	nodeOwner := metav1.OwnerReference{
		APIVersion: "v1",
		Kind:       "Node",
		Name:       node.Name,
		UID:        node.UID,
	}
	Expect(incident.OwnerReferences).To(
		ConsistOf(nodeOwner),
		"the Node owns its Incident, so the garbage collector deletes it with the Node",
	)

	selector := &incidentv1alpha1.EntitySelector{Kind: incidentv1alpha1.EntityKindNode, Match: node.Name}
	nodeImpact := incidentv1alpha1.Impact{
		Reason:         failure.GetReason(),
		Agent:          agent,
		Revision:       1,
		RecoveryLadder: convert.RecoveryLadder(failure.GetRemediationLadder()),
	}
	Expect(incident.Spec.Incidents).To(ConsistOf(
		And(
			HaveField("Type", incidentv1alpha1.IncidentTypeDeviceFailed),
			HaveField("Selector", BeNil()),
			HaveField("Impact", BeEmpty()),
		),
		And(
			HaveField("Type", incidentv1alpha1.IncidentTypeDeviceDegraded),
			HaveField("Selector", BeNil()),
			HaveField("Impact", BeEmpty()),
		),
		And(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeFailed),
			HaveField("Selector", selector),
			HaveField("Impact", ConsistOf(nodeImpact)),
		),
		And(
			HaveField("Type", incidentv1alpha1.IncidentTypeNodeDegraded),
			HaveField("Selector", selector),
			HaveField("Impact", BeEmpty()),
		),
	))
	Expect(incident.ManagedFields).To(ConsistOf(
		And(
			HaveField("Manager", sharedtypes.IncidentService),
			HaveField("Operation", metav1.ManagedFieldsOperationUpdate),
		),
		And(
			HaveField("Manager", impactsManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")),
			HaveField("Operation", metav1.ManagedFieldsOperationApply),
		),
	))
}

// expectReport checks a report of the failure of the agent on the node that k8sClient reads.
func expectReport(ctx context.Context, kubeClient client.Client, node *corev1.Node, failure *incidentv1.Incident) {
	GinkgoHelper()

	Expect(reportsOf(ctx, kubeClient, node.Name, failure)).To(ContainElement(And(
		HaveField("Name", MatchRegexp(uuidV7Name)),
		HaveField("ManagedFields", ContainElement(HaveField("Manager", sharedtypes.IncidentService))),
	)))
}

// expectTwoAgents reports the failure of a new node as two agents, and checks the Incident that k8sClient reads.
func expectTwoAgents(ctx context.Context, full *fullServer, kubeClient client.Client) {
	GinkgoHelper()

	node := newNode(ctx)
	second := tokenOf(ctx, secondAccount)
	reason := nodeFailure(node.Name).GetReason()

	Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())
	Expect(full.reportAs(ctx, second, node.Name, nodeFailure(node.Name))).To(Succeed())

	incident := getIncident(ctx, kubeClient, node.Name)
	Expect(entryOf(incident, incidentv1alpha1.IncidentTypeNodeFailed).Impact).To(ConsistOf(
		And(
			HaveField("Entity", ""),
			HaveField("Reason", reason),
			HaveField("Agent", agent),
			HaveField("Resolved", false),
		),
		And(
			HaveField("Entity", ""),
			HaveField("Reason", reason),
			HaveField("Agent", secondAgent),
			HaveField("Resolved", false),
		),
	))
	Expect(incident.ManagedFields).To(ConsistOf(
		And(
			HaveField("Manager", sharedtypes.IncidentService),
			HaveField("Operation", metav1.ManagedFieldsOperationUpdate),
		),
		And(
			HaveField("Manager", impactsManager(agent, incidentv1alpha1.IncidentTypeNodeFailed, "")),
			HaveField("Operation", metav1.ManagedFieldsOperationApply),
		),
		And(
			HaveField("Manager", impactsManager(secondAgent, incidentv1alpha1.IncidentTypeNodeFailed, "")),
			HaveField("Operation", metav1.ManagedFieldsOperationApply),
		),
	))

	resolvedIncident := nodeFailure(node.Name)
	resolvedIncident.Status = incidentv1.IncidentStatus_RESOLVED
	resolvedIncident.RemediationLadder = nil
	Expect(full.reportAs(ctx, second, node.Name, resolvedIncident)).To(Succeed())

	nodeFailedEntry := entryOf(getIncident(ctx, kubeClient, node.Name), incidentv1alpha1.IncidentTypeNodeFailed)
	Expect(nodeFailedEntry.Impact).To(ConsistOf(
		And(HaveField("Agent", agent), HaveField("Reason", reason), HaveField("Resolved", false)),
		And(HaveField("Agent", secondAgent), HaveField("Reason", reason), HaveField("Resolved", true)),
	))
}

// specJSON returns the JSON value of a report spec, which a comparison reads with no order of the keys.
func specJSON(spec *incidentv1alpha1.IncidentReportSpec) any {
	GinkgoHelper()

	data, err := json.Marshal(spec)
	Expect(err).NotTo(HaveOccurred())

	var value any
	Expect(json.Unmarshal(data, &value)).To(Succeed())

	return value
}

// allReports returns each IncidentReport that reader reads, from the pages of a list with the largest limit.
func allReports(ctx context.Context, reader client.Reader) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	var (
		reports       []incidentv1alpha1.IncidentReport
		continueToken string
	)

	for {
		page := &incidentv1alpha1.IncidentReportList{}
		Expect(reader.List(ctx, page, client.Limit(incidentreport.MaxListLimit), client.Continue(continueToken))).To(Succeed())

		reports = append(reports, page.Items...)

		if page.Continue == "" {
			return reports
		}

		continueToken = page.Continue
	}
}

// reportsOf returns the IncidentReports that k8sClient reads with the spec of the report of the incident of the agent.
func reportsOf(
	ctx context.Context,
	kubeClient client.Client,
	nodeName string,
	incident *incidentv1.Incident,
) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	spec, err := convert.IncidentReportSpec(nodeName, agent, incident)
	Expect(err).NotTo(HaveOccurred())

	want := specJSON(&spec)

	var reports []incidentv1alpha1.IncidentReport

	for _, report := range allReports(ctx, kubeClient) {
		if reflect.DeepEqual(specJSON(&report.Spec), want) {
			reports = append(reports, report)
		}
	}

	return reports
}

// The incident service in the CRD mode, which writes the Incidents and then the IncidentReports to envtest.
var _ = Describe("The apiserver with its incident service in the CRD mode", Ordered, func() {
	var (
		full  *fullServer
		admin *rest.Config
	)

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(ctx, apiservertesting.Options{})

		var err error

		admin, err = full.server.ClientConfig(env, "apiserver-full-admin", "system:masters")
		Expect(err).NotTo(HaveOccurred())
	})

	// NVSentinel: store-client/pkg/datastore/providers/kubernetes/writer_test.go: TestApplyHealthEvents_NewFault_CreatesObjectOwnedByNode
	It("writes the Incident of the node of a report on its gRPC API, and then the IncidentReport: custom resources",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			Expect(full.report(ctx, node.Name, failure)).To(Succeed())
			expectWritten(ctx, env.Client, node, failure)
		},
	)

	It("reads the UID of the Node of each call from its Node cache, with no read of the Node from the kube-apiserver: "+
		"a replaced Node gets the refusal of a missing Node until the cache has the new UID",
		func(ctx SpecContext) {
			node := newNode(ctx)
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).
				To(Succeed(), "the ClusterRole of the apiserver has no get of the Nodes")

			incident := &incidentv1alpha1.Incident{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}
			Expect(env.Client.Delete(ctx, node)).To(Succeed())
			Expect(env.Client.Delete(ctx, incident)).To(Succeed(), "the garbage collector deletes the Incident of the Node")
			Eventually(ctx, full.cachedUID(ctx, node.Name)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(BeEmpty())

			err := full.reportOnce(ctx, full.agentToken, node.Name, nodeFailure(node.Name))
			Expect(err).To(haveCode(codes.Unavailable))
			Expect(err).To(MatchError(ContainSubstring(sharederrors.ErrNoNode.Error())))
			expectNoIncident(ctx, node.Name)

			replaced := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: node.Name}}
			Expect(env.Client.Create(ctx, replaced)).To(Succeed())
			Eventually(ctx, full.cachedUID(ctx, replaced.Name)).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Equal(replaced.UID))

			failure := nodeFailure(replaced.Name)
			Expect(full.reportOnce(ctx, full.agentToken, replaced.Name, failure)).To(Succeed())
			expectWritten(ctx, env.Client, replaced, failure)
		},
	)

	It("adds the readiness of the gRPC server and the first list of the Node cache to /readyz", func(ctx SpecContext) {
		readyz := func() string {
			_, body := tryGet(ctx, admin, "/readyz?verbose", "")

			return string(body)
		}

		Eventually(ctx, readyz).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(And(ContainSubstring("[+]grpc ok"), ContainSubstring("[+]node-cache ok")))
	})

	It("stops its gRPC server and its API at a clean shutdown", func(ctx SpecContext) {
		Expect(full.server.Stop()).To(Succeed())

		connect, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()

		Expect(full.report(connect, "")).To(HaveOccurred())
		Expect(tryGet(ctx, admin, "/readyz", "")).To(BeZero())
	})
})

// The incident service in the MongoDB mode, which writes with the loopback client of the apiserver.
var _ = Describe("The apiserver with its incident service in the MongoDB mode", Ordered, func() {
	var (
		full     *fullServer
		admin    *rest.Config
		served   client.Client
		database string
	)

	BeforeAll(func(ctx SpecContext) {
		database = replicaSet.NewDatabase()
		full = startFullServer(ctx, apiservertesting.Options{MongoDB: replicaSet}, "--mongodb-database="+database)

		var err error

		admin, err = full.server.AdminConfig(ctx, env, "apiserver-mongodb-full-admin")
		Expect(err).NotTo(HaveOccurred())

		served = incidentsClient(admin)
	})

	It("writes the Incident and then the IncidentReport in its own group, with the loopback client",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			Expect(full.report(ctx, node.Name, failure)).To(Succeed())
			expectWritten(ctx, served, node, failure)

			err := env.Client.Get(ctx, client.ObjectKey{Name: node.Name}, &incidentv1alpha1.Incident{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())
		},
	)

	It("keeps the impacts of two agents of one node through its own server-side apply: an apply of each agent as "+
		"its field manager, with the keys <agent>/<Reason>, and a resolution of one agent that leaves the other",
		func(ctx SpecContext) {
			expectTwoAgents(ctx, full, served)
		},
	)

	It("keeps responsePaused of an Incident that a user paused, when an agent reports a new failure of the node",
		func(ctx SpecContext) {
			node := newNode(ctx)
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

			incident := getIncident(ctx, served, node.Name)
			patch := client.MergeFrom(incident.DeepCopy())
			incident.Spec.ResponsePaused = true
			Expect(served.Patch(ctx, incident, patch)).To(Succeed())

			Expect(full.report(ctx, node.Name, withReason(nodeFailure(node.Name), "GpuXidError"))).To(Succeed())

			paused := getIncident(ctx, served, node.Name)
			Expect(paused.Spec.ResponsePaused).To(BeTrue())
			Expect(entryOf(paused, incidentv1alpha1.IncidentTypeNodeFailed).Impact).To(ConsistOf(
				And(agentImpact(agent, "DeviceFellOffBus"), HaveField("Resolved", false)),
				And(agentImpact(agent, "GpuXidError"), HaveField("Resolved", false)),
			))
		},
	)

	It("replies Unavailable and writes no Incident when MongoDB refuses the write, and writes the Incident when the "+
		"agent sends the call again",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failObjects(ctx, database, "insert")

			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(haveCode(codes.Unavailable))

			err := served.Get(ctx, client.ObjectKey{Name: node.Name}, &incidentv1alpha1.Incident{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue())

			Expect(replicaSet.FailCommandOff(ctx)).To(Succeed())
			Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

			nodeFailedEntry := entryOf(getIncident(ctx, served, node.Name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailedEntry.Impact).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))
		},
	)
})

// blockedInserts returns the data of a fail point that holds an insert into the Incidents of the database.
func blockedInserts(database string, blockMilliseconds int) bson.D {
	return bson.D{
		{Key: "blockConnection", Value: true},
		{Key: "blockTimeMS", Value: blockMilliseconds},
		{Key: "namespace", Value: database + ".incidents_objects"},
	}
}

// shutdownDelay is the shutdown delay of the apiserver of the spec of the shutdown: longer than the blocked insert.
const shutdownDelay = 5 * time.Second

// A whole apiserver in the MongoDB mode that stops while a call waits for MongoDB.
var _ = Describe("The shutdown of the apiserver in the MongoDB mode", func() {
	It("lets a call in flight end with OK within the shutdown delay, and writes its Incident before the apiserver stops",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			full := startFullServer(
				ctx,
				apiservertesting.Options{MongoDB: replicaSet},
				"--mongodb-database="+database,
				"--shutdown-delay-duration="+shutdownDelay.String(),
			)

			admin, err := full.server.AdminConfig(ctx, env, "apiserver-shutdown-admin")
			Expect(err).NotTo(HaveOccurred())

			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			blocked := blockedInserts(database, 2000)
			Expect(replicaSet.FailCommand(ctx, 1, []string{"insert"}, blocked)).To(Succeed())
			DeferCleanup(replicaSet.FailCommandOff)

			reply := make(chan error, 1)

			go func() { reply <- full.report(ctx, node.Name, failure) }()

			writtenReports := func() []incidentv1alpha1.IncidentReport {
				return reportsOf(ctx, incidentsClient(admin), node.Name, failure)
			}

			Eventually(ctx, writtenReports).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				ShouldNot(BeEmpty())

			Expect(full.server.Stop()).To(Succeed())

			var replied error
			Eventually(reply).Should(Receive(&replied))
			Expect(replied).NotTo(HaveOccurred())

			restarted, err := apiservertesting.StartTestServer(
				ctx,
				serverKubeconfig,
				certDir,
				apiservertesting.Options{MongoDB: replicaSet},
				"--mongodb-database="+database,
			)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(restarted.Stop)

			config, err := restarted.AdminConfig(ctx, env, "apiserver-after-shutdown-admin")
			Expect(err).NotTo(HaveOccurred())

			restartedIncident := getIncident(ctx, incidentsClient(config), node.Name)
			nodeFailedEntry := entryOf(restartedIncident, incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailedEntry.Impact).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))
		},
	)
})

// undecodableCodec sends a request that is not a protobuf message, with the name of the codec of protobuf.
type undecodableCodec struct{}

// Marshal returns a truncated varint: no protobuf message.
func (undecodableCodec) Marshal(any) ([]byte, error) {
	return []byte{0xff, 0xff, 0xff, 0xff}, nil
}

// Unmarshal reads no reply: the specs expect a refusal.
func (undecodableCodec) Unmarshal([]byte, any) error {
	return nil
}

// Name is the name of the codec of protobuf, so the server decodes the request with it.
func (undecodableCodec) Name() string {
	return "proto"
}

// A whole apiserver in the MongoDB mode with a limit of one call in flight, which a call that waits for MongoDB holds.
var _ = Describe("The limit of calls in flight of the apiserver in the MongoDB mode", func() {
	It("refuses each call over the limit at once with ResourceExhausted, before the decode of the request, the token "+
		"check and the authentication, and with no write, and takes calls again after the call in flight ends",
		func(ctx SpecContext) {
			database := replicaSet.NewDatabase()
			full := startFullServer(
				ctx,
				apiservertesting.Options{MongoDB: replicaSet},
				"--mongodb-database="+database,
				"--grpc-max-calls-in-flight=1",
			)

			admin, err := full.server.AdminConfig(ctx, env, "apiserver-call-limit-admin")
			Expect(err).NotTo(HaveOccurred())

			served := incidentsClient(admin)
			node := newNode(ctx)
			other := newNode(ctx)
			failure := nodeFailure(node.Name)

			blocked := blockedInserts(database, 3000)
			Expect(replicaSet.FailCommand(ctx, 1, []string{"insert"}, blocked)).To(Succeed())
			DeferCleanup(replicaSet.FailCommandOff)

			reply := make(chan error, 1)

			go func() { reply <- full.report(ctx, node.Name, failure) }()

			writtenReports := func() []incidentv1alpha1.IncidentReport {
				return reportsOf(ctx, served, node.Name, failure)
			}

			Eventually(ctx, writtenReports).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				ShouldNot(BeEmpty(), "the call writes its IncidentReport, and waits for the write of its Incident")

			Expect(full.report(ctx, other.Name, nodeFailure(other.Name))).To(
				haveCode(codes.ResourceExhausted),
				"a call of another node",
			)
			Expect(full.reportAs(ctx, "", other.Name, nodeFailure(other.Name))).To(
				haveCode(codes.ResourceExhausted),
				"a call with no token, which the limit refuses before the token check",
			)

			_, err = full.incidents.Report(
				ctx,
				&incidentv1.Incidents{},
				grpc.ForceCodec(undecodableCodec{}),
				grpc.PerRPCCredentials(full.agentToken),
			)
			Expect(err).To(haveCode(codes.ResourceExhausted), "a call with a request that gRPC cannot decode")

			var replied error
			Eventually(reply).
				WithTimeout(eventuallyTimeout).
				Should(Receive(&replied))
			Expect(replied).NotTo(HaveOccurred())

			err = served.Get(ctx, client.ObjectKey{Name: other.Name}, &incidentv1alpha1.Incident{})
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "a refused call writes nothing")

			Expect(full.report(ctx, other.Name, nodeFailure(other.Name))).To(Succeed())

			nodeFailedEntry := entryOf(getIncident(ctx, served, other.Name), incidentv1alpha1.IncidentTypeNodeFailed)
			Expect(nodeFailedEntry.Impact).To(ConsistOf(agentImpact(agent, "DeviceFellOffBus")))
		},
	)
})
