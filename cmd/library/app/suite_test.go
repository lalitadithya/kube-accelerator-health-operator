package app_test

import (
	"context"
	"io"
	"net/http"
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

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/v1alpha1"
	librarytesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/library/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/store"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestLibrary runs the library in process against the API server of envtest. The library authenticates and authorizes
// its clients with that API server, with the rights that the chart gives it. The specs send their requests to the
// library directly: envtest has no aggregator. The end-to-end tests in test/e2e/library send them through the
// kube-apiserver.
//
// The suite runs two libraries, with the options of the command (cmd/library/app/testing). The specs of get and list
// read a library with two reports. The specs of create write to a second library, so that the reports of the first
// library do not change.
func TestLibrary(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Library Server Suite")
}

// The users of the specs. The user of the library is librarytesting.ServerUser.
const (
	// adminUser is in the group system:masters, which the library allows with no SubjectAccessReview.
	adminUser = "library-admin"
	// viewerUser has a binding to the ClusterRole of the readers of the chart.
	viewerUser = "library-viewer"
	// writerUser has a binding to the ClusterRole of the writers of the chart.
	writerUser = "library-writer"
	// nobodyUser has no binding.
	nobodyUser = "library-nobody"
	// libraryGroupVersion is the API group and the version of the library, as a path of the API.
	libraryGroupVersion = "/apis/library.accelerator-health.node.x-k8s.io/v1alpha1"
)

var (
	// env is the API server that the library delegates to.
	env *testenv.Environment

	// admin, viewer and nobody are the client configurations of the library with reports, for the users of the specs.
	admin, viewer, nobody *rest.Config

	// anonymous is the client configuration of the library with reports, with no credentials.
	anonymous *rest.Config

	// writer and reader are the client configurations of the library of the create specs. writer is writerUser, and
	// reader is viewerUser.
	writer, reader *rest.Config

	// now is the time of the clock of the table.
	now = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)
)

// nodeReport is a report of a failure of a node, with every field of the spec.
var nodeReport = &library.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-node",
		UID:               types.UID("6b1d4e3c-0001-4c6a-9d7e-8f2a1b3c4d5e"),
		Labels:            map[string]string{"example.com/pool": "training"},
		CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
	},
	Spec: library.IncidentReportSpec{
		Impact:         library.Impact{Scope: library.ScopeNode, ComponentKind: "node", Name: "node-1", Node: "node-1"},
		Agent:          "health-check",
		Reason:         "DeviceFellOffBus",
		Status:         library.IncidentStatusCritical,
		RecoveryLadder: []library.RecoveryStep{{Scope: library.ScopeNode, SuggestedAction: "REBOOT"}},
		Measurements: map[string]runtime.RawExtension{
			"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
		},
		StartTime:       &metav1.Time{Time: now.Add(-6 * time.Minute)},
		ValidationTests: []string{"dcgm-diag-test"},
	},
}

// gpuReport is a report of a failure of a GPU.
var gpuReport = &library.IncidentReport{
	ObjectMeta: metav1.ObjectMeta{
		Name:              "report-gpu",
		Labels:            map[string]string{"example.com/pool": "inference"},
		CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
	},
	Spec: library.IncidentReportSpec{
		Impact: library.Impact{Scope: library.ScopeDevice, ComponentKind: "GPU", ID: "gpu-1a2b", Node: "node-2"},
		Agent:  "gpu-health-monitor",
		Reason: "GpuDoubleBitEccError",
		Status: library.IncidentStatusWarning,
		RecoveryLadder: []library.RecoveryStep{{Scope: library.ScopeDevice,
			SuggestedAction: "COMPONENT_RESET"}},
	},
}

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	certDir := GinkgoT().TempDir()

	kubeconfig, err := librarytesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	clock := testingclock.NewFakePassiveClock(now)

	library, err := librarytesting.StartTestServer(ctx, kubeconfig, certDir, store.NewMemory(nodeReport, gpuReport),
		clock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(library.Stop)

	// The second library finds the certificate of the first library in certDir, and uses it too.
	writeLibrary, err := librarytesting.StartTestServer(ctx, kubeconfig, certDir, store.NewMemory(), clock)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(writeLibrary.Stop)

	anonymous = &rest.Config{Host: library.URL, Timeout: 10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: library.CA}}
	admin = userConfig(library, adminUser, "system:masters")
	viewer = userConfig(library, viewerUser)
	nobody = userConfig(library, nobodyUser)
	reader = userConfig(writeLibrary, viewerUser)

	readerBinding(ctx, rbacv1.Subject{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: viewerUser})

	for _, config := range []*rest.Config{admin, reader} {
		Eventually(ctx, func() int {
			code, _ := tryGet(ctx, config, libraryGroupVersion+"/incidentreports", "")

			return code
		}).Should(Equal(http.StatusOK), config.Host)
	}

	// The binding of the writer must work before the first spec.
	writer, err = writeLibrary.WriterConfig(ctx, env, writerUser)
	Expect(err).NotTo(HaveOccurred())
})

// userConfig adds a user with a client certificate of the API server of envtest, in the groups, and returns its client
// configuration of the library.
func userConfig(library *librarytesting.TestServer, name string, groups ...string) *rest.Config {
	GinkgoHelper()

	config, err := library.ClientConfig(env, name, groups...)
	Expect(err).NotTo(HaveOccurred())

	return config
}

// readerBinding binds the ClusterRole of the readers to the subject, and deletes the binding after the suite or the
// spec.
func readerBinding(ctx context.Context, subject rbacv1.Subject) {
	GinkgoHelper()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: librarytesting.ReaderRole + "-"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: librarytesting.ReaderRole},
		Subjects:   []rbacv1.Subject{subject},
	}
	Expect(env.Client.Create(ctx, binding)).To(Succeed())
	DeferCleanup(func(ctx SpecContext) {
		Expect(client.IgnoreNotFound(env.Client.Delete(ctx, binding))).To(Succeed())
	})
}

// tryGet sends a GET of path to the library as the user of config, with the Accept header when it is not empty. It
// returns the status code and the body, or 0 when the library does not answer.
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

// get is tryGet, and fails the spec when the library does not answer.
func get(ctx context.Context, config *rest.Config, path, accept string) (int, []byte) {
	GinkgoHelper()

	code, body := tryGet(ctx, config, path, accept)
	Expect(code).NotTo(BeZero(), "the library did not answer GET %s", path)

	return code, body
}

// libraryClient returns a REST client of the API group of the library, for the user of config.
func libraryClient(config *rest.Config) *rest.RESTClient {
	GinkgoHelper()

	groupConfig := rest.CopyConfig(config)
	groupConfig.APIPath = "/apis"
	groupConfig.GroupVersion = &v1alpha1.SchemeGroupVersion
	groupConfig.NegotiatedSerializer = apiserver.Codecs.WithoutConversion()

	restClient, err := rest.RESTClientFor(groupConfig)
	Expect(err).NotTo(HaveOccurred())

	return restClient
}
