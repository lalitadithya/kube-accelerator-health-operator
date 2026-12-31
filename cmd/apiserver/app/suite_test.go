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

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb/mongodbtest"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestAPIServer runs the specs of the apiserver in process against envtest, with the rights of the chart.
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
	// groupVersionPath is the API group and the version of the apiserver, as a path of the API.
	groupVersionPath = "/apis/api.accelerator-health.node.x-k8s.io/v1alpha1"
)

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 30 * time.Second
	// pollingInterval is the time between two tries of an Eventually.
	pollingInterval = 100 * time.Millisecond
)

var (
	// env is the API server that the apiserver delegates to.
	env *testenv.Environment

	// admin is the client configuration of the apiserver with reports, for a user in the group system:masters.
	admin *rest.Config

	// anonymous is the client configuration of the apiserver with reports, with no credentials.
	anonymous *rest.Config

	// writer is the client configuration of writerUser for the apiserver of the creates.
	writer *rest.Config
	// reader is the client configuration of viewerUser for the apiserver of the creates.
	reader *rest.Config

	// incidentsServer is the apiserver that serves the Incidents through the watch cache.
	incidentsServer *apiservertesting.TestServer
	// incidentsAdmin is the client configuration of incidentsServer for a user in the group system:masters.
	incidentsAdmin *rest.Config

	// serverKubeconfig is the kubeconfig of the user of the apiservers.
	serverKubeconfig string
	// certDir holds the certificate of the apiservers.
	certDir string

	// replicaSet is the MongoDB of the apiservers that keep resources in MongoDB.
	replicaSet *mongodbtest.Server

	// now is the time of the clock of the table.
	now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)
)

// nodeReport is a report of a failure of a node, with every field of the spec.
var nodeReport = &incidentv1alpha1.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-node",
		UID:               types.UID("6b1d4e3c-0001-4c6a-9d7e-8f2a1b3c4d5e"),
		Labels:            map[string]string{"example.com/pool": "training"},
		CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
	},
	Spec: incidentv1alpha1.IncidentReportSpec{
		Node: "node-1",
		Impacts: []incidentv1alpha1.ReportImpact{{
			Scope:         incidentv1alpha1.ScopeNode,
			ComponentKind: "node",
			Name:          "node-1",
		}},
		Agent:          "monitors/health-check",
		Reason:         "DeviceFellOffBus",
		Status:         incidentv1alpha1.ReportStatusCritical,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
		Measurements: map[string]runtime.RawExtension{
			"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
		},
		ValidationTests: []string{"dcgm-diag-test"},
	},
}

// gpuReport is a report of a failure of a GPU.
var gpuReport = &incidentv1alpha1.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-gpu",
		Labels:            map[string]string{"example.com/pool": "inference"},
		CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
	},
	Spec: incidentv1alpha1.IncidentReportSpec{
		Node: "node-2",
		Impacts: []incidentv1alpha1.ReportImpact{{
			Scope:         incidentv1alpha1.ScopeDevice,
			ComponentKind: "gpu",
			ID:            "gpu-1a2b",
		}},
		Agent:          "monitors/gpu-health-monitor",
		Reason:         "GpuDoubleBitEccError",
		Status:         incidentv1alpha1.ReportStatusWarning,
		RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"}},
	},
}

// rackReport is a resolved report of a group of nodes and of a GPU with no identifier, with no recovery ladder.
var rackReport = &incidentv1alpha1.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-rack",
		CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Minute)),
	},
	Spec: incidentv1alpha1.IncidentReportSpec{
		Node: "node-3",
		Impacts: []incidentv1alpha1.ReportImpact{
			{
				Scope:         incidentv1alpha1.ScopeNodeGroup,
				ComponentKind: "nodegroup",
				Label:         "rack=rack-10",
			},
			{
				Scope:         incidentv1alpha1.ScopeDevice,
				ComponentKind: "gpu",
			},
		},
		Agent:  "monitors/rack-monitor",
		Reason: "RackPowerLost",
		Status: incidentv1alpha1.ReportStatusResolved,
	},
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	certDir = GinkgoT().TempDir()

	serverKubeconfig, err = apiservertesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	for _, account := range []string{agentAccount, secondAccount} {
		bindRole(ctx, account, apiservertesting.AdminAllRole)
	}

	nodeFailedPolicy := &incidentv1alpha1.PipelinePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "apiserver-specs"},
		Spec: incidentv1alpha1.PipelinePolicySpec{
			Rules: []incidentv1alpha1.PipelineRule{{
				Name: "node-failures",
				Match: incidentv1alpha1.Match{
					All: []incidentv1alpha1.Rule{{
						Kind:       incidentv1alpha1.RuleKindIncident,
						Expression: "incident.type == 'NodeFailed'",
					}},
				},
				Quarantine: &incidentv1alpha1.QuarantinePolicy{Enabled: false},
			}},
		},
	}
	Expect(env.Client.Create(ctx, nodeFailedPolicy)).To(Succeed())

	kubeconfig := serverKubeconfig

	readWriteOptions := apiservertesting.Options{Clock: testingclock.NewFakePassiveClock(now)}

	replicaSet, err = mongodbtest.Start(ctx, mongodbtest.Options{URI: os.Getenv(mongodbtest.URIEnv)})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(replicaSet.Stop)

	readWriteOptions.MongoDB = replicaSet

	readDatabase := replicaSet.NewDatabase()
	Expect(apiservertesting.SeedReports(ctx, replicaSet, readDatabase, nodeReport, gpuReport, rackReport)).To(Succeed())

	readServer, err := apiservertesting.StartTestServer(
		ctx,
		kubeconfig,
		certDir,
		readWriteOptions,
		"--mongodb-database="+readDatabase,
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(readServer.Stop)

	writeServer, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, readWriteOptions)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(writeServer.Stop)

	anonymous = &rest.Config{
		Host:            readServer.URL,
		Timeout:         10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: readServer.CA},
	}
	admin = userConfig(readServer, adminUser, "system:masters")
	reader = userConfig(writeServer, viewerUser)

	viewer := rbacv1.Subject{
		Kind:     rbacv1.UserKind,
		APIGroup: rbacv1.GroupName,
		Name:     viewerUser,
	}
	readerBinding(ctx, viewer)

	for _, config := range []*rest.Config{admin, reader} {
		listCode := func() int {
			code, _ := tryGet(ctx, config, groupVersionPath+"/incidentreports?limit=1", "")

			return code
		}

		Eventually(ctx, listCode).
			WithTimeout(eventuallyTimeout).
			WithPolling(pollingInterval).
			Should(Equal(http.StatusOK), config.Host)
	}

	writer, err = writeServer.WriterConfig(ctx, env, writerUser)
	Expect(err).NotTo(HaveOccurred())

	incidentsOptions := apiservertesting.Options{Clock: readWriteOptions.Clock, MongoDB: replicaSet}

	incidentsServer, err = apiservertesting.StartTestServer(
		ctx,
		kubeconfig,
		certDir,
		incidentsOptions,
		"--incident-controller-service-account="+metav1.NamespaceDefault+":"+incidentControllerAccount,
	)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(incidentsServer.Stop)

	incidentsAdmin, err = incidentsServer.AdminConfig(ctx, env, "apiserver-incidents-admin")
	Expect(err).NotTo(HaveOccurred())
})

// userConfig adds a user of envtest in the groups, and returns its client configuration of the apiserver.
func userConfig(testServer *apiservertesting.TestServer, name string, groups ...string) *rest.Config {
	GinkgoHelper()

	config, err := testServer.ClientConfig(env, name, groups...)
	Expect(err).NotTo(HaveOccurred())

	return config
}

// readerBinding binds the ClusterRole of the readers to the subject until the end of the suite or of the spec.
func readerBinding(ctx context.Context, subject rbacv1.Subject) {
	GinkgoHelper()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: apiservertesting.ReaderRole + "-"},
		RoleRef: rbacv1.RoleRef{
			APIGroup: rbacv1.GroupName,
			Kind:     "ClusterRole",
			Name:     apiservertesting.ReaderRole,
		},
		Subjects: []rbacv1.Subject{subject},
	}
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// tryGet sends a GET of path as the user of config, and returns the status code and the body, or 0 with no answer.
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
	groupConfig.GroupVersion = &incidentv1alpha1.APIGroupVersion
	groupConfig.NegotiatedSerializer = server.Codecs.WithoutConversion()

	restClient, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return restClient
}
