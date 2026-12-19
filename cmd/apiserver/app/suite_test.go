package app_test

import (
	"context"
	"io"
	"net/http"
	"os"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	testingclock "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestAPIServer runs the apiserver in process against envtest. The apiserver authenticates and authorizes its clients
// with envtest, with the rights of the chart. The specs send their requests to the apiserver directly, because envtest
// has no aggregator.
//
// The suite runs three apiservers in the MongoDB mode, with the options of the command, each on its own database of
// MongoDB. The specs of get and list read an apiserver with two reports. The specs of create write to a second
// apiserver, so the first keeps its reports. The specs of the Incidents read and write the third, through the watch
// cache. The specs of the incident service run whole apiservers of their own in both modes, with their gRPC servers.
// The specs of two replicas run two apiservers on one database.
func TestAPIServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API Server Suite")
}

// The users of the specs. The user of the apiserver is apiservertesting.ServerUser.
const (
	// adminUser is in the group system:masters, which the apiserver allows with no SubjectAccessReview.
	adminUser = "apiserver-admin"
	// viewerUser has a binding to the ClusterRole of the readers of the chart.
	viewerUser = "apiserver-viewer"
	// writerUser has a binding to the ClusterRole of the writers of the chart.
	writerUser = "apiserver-writer"
	// nobodyUser has no binding.
	nobodyUser = "apiserver-nobody"
	// groupVersionPath is the API group and the version of the apiserver, as a path of the API.
	groupVersionPath = "/apis/api.accelerator-health.node.x-k8s.io/v1alpha1"
)

var (
	// env is the API server that the apiserver delegates to.
	env *testenv.Environment

	// admin, viewer and nobody are the client configurations of the apiserver with reports, for the users of the specs.
	admin, viewer, nobody *rest.Config

	// anonymous is the client configuration of the apiserver with reports, with no credentials.
	anonymous *rest.Config

	// writer and reader are the client configurations of the apiserver of the create specs. writer is writerUser, and
	// reader is viewerUser.
	writer, reader *rest.Config

	// incidentsServer is the apiserver that serves the Incidents through the watch cache, and incidentsAdmin is its
	// client configuration for a user in the group system:masters.
	incidentsServer *apiservertesting.TestServer
	incidentsAdmin  *rest.Config

	// serverKubeconfig is the kubeconfig of the user of the apiservers, and certDir holds their certificate.
	serverKubeconfig, certDir string

	// replicaSet is the MongoDB of the apiservers that keep resources in MongoDB.
	replicaSet *mongodbtest.Server

	// now is the time of the clock of the table.
	now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)
)

// nodeReport is a report of a failure of a node, with every field of the spec.
var nodeReport = &v1alpha1.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-node",
		UID:               types.UID("6b1d4e3c-0001-4c6a-9d7e-8f2a1b3c4d5e"),
		Labels:            map[string]string{"example.com/pool": "training"},
		CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
	},
	Spec: v1alpha1.IncidentReportSpec{
		Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ScopeNode, ComponentKind: "node", Name: "node-1",
			Node: "node-1"},
		Agent:          "health-check",
		Reason:         "DeviceFellOffBus",
		Status:         v1alpha1.ReportStatusCritical,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
		Measurements: map[string]runtime.RawExtension{
			"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
		},
		StartTime:       &metav1.Time{Time: now.Add(-6 * time.Minute)},
		ValidationTests: []string{"dcgm-diag-test"},
	},
}

// gpuReport is a report of a failure of a GPU.
var gpuReport = &v1alpha1.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-gpu",
		Labels:            map[string]string{"example.com/pool": "inference"},
		CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
	},
	Spec: v1alpha1.IncidentReportSpec{
		Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ScopeDevice, ComponentKind: "GPU", ID: "gpu-1a2b",
			Node: "node-2"},
		Agent:  "gpu-health-monitor",
		Reason: "GpuDoubleBitEccError",
		Status: v1alpha1.ReportStatusWarning,
		RecoveryLadder: []v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeDevice,
			Action: "COMPONENT_RESET"}},
	},
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	certDir = GinkgoT().TempDir()

	serverKubeconfig, err = apiservertesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	// The whole apiservers read the PipelinePolicies when they start. This policy keeps the node failures of the
	// specs: the safeguards drop the incidents that no rule can select.
	nodeFailures := &v1alpha1.PipelinePolicy{ObjectMeta: metav1.ObjectMeta{Name: "apiserver-specs"},
		Spec: v1alpha1.PipelinePolicySpec{Rules: []v1alpha1.PipelineRule{{Name: "node-failures",
			Match: v1alpha1.Match{All: []v1alpha1.Rule{{Kind: v1alpha1.RuleKindIncident,
				Expression: "incident.type == 'NodeFailed'"}}},
			Quarantine: &v1alpha1.QuarantineSection{Enabled: false}}}}}
	Expect(env.Client.Create(ctx, nodeFailures)).To(Succeed())

	kubeconfig := serverKubeconfig

	// The options of the read and write apiservers: the clock of the table, and MongoDB below.
	clock := apiservertesting.Options{Clock: testingclock.NewFakePassiveClock(now)}

	// The MongoDB of the apiservers is the replica set of MONGODB_URI, or a container that the suite starts with
	// docker.
	replicaSet, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replicaSet.Stop)

	clock.MongoDB = replicaSet

	// The first apiserver serves the reports that the suite writes to its database first.
	readDatabase := replicaSet.NewDatabase()
	Expect(apiservertesting.SeedReports(ctx, replicaSet, readDatabase, nodeReport, gpuReport)).To(Succeed())

	readServer, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, clock,
		"--mongodb-database="+readDatabase)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(readServer.Stop)

	// The second apiserver finds the certificate of the first apiserver in certDir, and uses it too.
	writeServer, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, clock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(writeServer.Stop)

	anonymous = &rest.Config{Host: readServer.URL, Timeout: 10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: readServer.CA}}
	admin = userConfig(readServer, adminUser, "system:masters")
	viewer = userConfig(readServer, viewerUser)
	nobody = userConfig(readServer, nobodyUser)
	reader = userConfig(writeServer, viewerUser)

	readerBinding(ctx, rbacv1.Subject{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: viewerUser})

	for _, config := range []*rest.Config{admin, reader} {
		Eventually(ctx, func() int {
			code, _ := tryGet(ctx, config, groupVersionPath+"/incidentreports", "")

			return code
		}).Should(Equal(http.StatusOK), config.Host)
	}

	// The binding of the writer must work before the first spec.
	writer, err = writeServer.WriterConfig(ctx, env, writerUser)
	Expect(err).NotTo(HaveOccurred())

	incidentsServer, err = apiservertesting.StartTestServer(ctx, kubeconfig, certDir, apiservertesting.Options{
		Clock: clock.Clock, MongoDB: replicaSet})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(incidentsServer.Stop)

	incidentsAdmin, err = incidentsServer.AdminConfig(ctx, env, "apiserver-incidents-admin")
	Expect(err).NotTo(HaveOccurred())
})

// userConfig adds a user with a client certificate of the API server of envtest, in the groups, and returns its client
// configuration of the apiserver.
func userConfig(testServer *apiservertesting.TestServer, name string, groups ...string) *rest.Config {
	GinkgoHelper()

	config, err := testServer.ClientConfig(env, name, groups...)
	Expect(err).NotTo(HaveOccurred())

	return config
}

// readerBinding binds the ClusterRole of the readers to the subject, and deletes the binding after the suite or the
// spec.
func readerBinding(ctx context.Context, subject rbacv1.Subject) {
	GinkgoHelper()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: apiservertesting.ReaderRole + "-"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: apiservertesting.ReaderRole},
		Subjects:   []rbacv1.Subject{subject},
	}
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// tryGet sends a GET of path to the apiserver as the user of config, with the Accept header when it is not empty. It
// returns the status code and the body, or 0 when the apiserver does not answer.
func tryGet(ctx context.Context, config *rest.Config, path, accept string) (int, []byte) {
	httpClient, err := rest.HTTPClientFor(config)
	if err != nil {
		return 0, nil
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, config.Host+path, nil)
	if err != nil {
		return 0, nil
	}

	if accept != "" {
		request.Header.Set("Accept", accept)
	}

	response, err := httpClient.Do(request)
	if err != nil {
		return 0, nil
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil
	}

	return response.StatusCode, body
}

// get is tryGet, and fails the spec when the apiserver does not answer.
func get(ctx context.Context, config *rest.Config, path, accept string) (int, []byte) {
	GinkgoHelper()

	code, body := tryGet(ctx, config, path, accept)
	Expect(code).NotTo(BeZero(), "the apiserver did not answer GET %s", path)

	return code, body
}

// groupClient returns a REST client of the API group of the apiserver, for the user of config.
func groupClient(config *rest.Config) *rest.RESTClient {
	GinkgoHelper()

	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &v1alpha1.APIGroupVersion
	groupConfig.NegotiatedSerializer = server.Codecs.WithoutConversion()

	restClient, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return restClient
}
