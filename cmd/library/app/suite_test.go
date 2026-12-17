package app

import (
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	testingclock "k8s.io/utils/clock/testing"
	netutils "k8s.io/utils/net"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/library/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/library/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/store"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestLibrary runs the library in process against the API server of envtest. The library authenticates and authorizes
// its clients with that API server, with the rights that the chart gives it. The specs send their requests to the
// library directly: envtest has no aggregator. The end-to-end tests in test/e2e/library send them through the
// kube-apiserver.
//
// The suite runs two libraries. The specs of get and list read a library with two reports. The specs of create write
// to a second library, so that the reports of the first library do not change.
func TestLibrary(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Library Server Suite")
}

// The users of the specs.
const (
	// serverUser is the user of the library: it sends the TokenReviews and the SubjectAccessReviews.
	serverUser = "library"
	// adminUser is in the group system:masters, which the library allows with no SubjectAccessReview.
	adminUser = "library-admin"
	// viewerUser has a binding to readerRole.
	viewerUser = "library-viewer"
	// writerUser has a binding to writerRole.
	writerUser = "library-writer"
	// nobodyUser has no binding.
	nobodyUser = "library-nobody"
	// readerRole is the ClusterRole of the users that read the reports, as in the chart.
	readerRole = "library-reader"
	// writerRole is the ClusterRole of the users that write the reports, as in the chart.
	writerRole = "library-writer"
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

	// The kube-apiserver writes the client CA to this ConfigMap after it starts. The library reads it when it starts.
	Eventually(ctx, func() (map[string]string, error) {
		configMap := &corev1.ConfigMap{}
		err := env.Client.Get(ctx, client.ObjectKey{Namespace: metav1.NamespaceSystem,
			Name: "extension-apiserver-authentication"}, configMap)

		return configMap.Data, err
	}).Should(HaveKey("client-ca-file"))

	certDir, err := os.MkdirTemp("", "library-specs-")
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(os.RemoveAll, certDir)

	kubeconfig := grantServerRights(ctx, certDir)
	serverURL := startLibrary(kubeconfig, certDir, store.NewMemory(nodeReport, gpuReport))
	// The second library finds the certificate of the first library in certDir, and uses it too.
	writeURL := startLibrary(kubeconfig, certDir, store.NewMemory())

	serverCA, err := os.ReadFile(filepath.Join(certDir, "apiserver.crt"))
	Expect(err).NotTo(HaveOccurred())

	anonymous = &rest.Config{Host: serverURL, Timeout: 10 * time.Second,
		TLSClientConfig: rest.TLSClientConfig{CAData: serverCA}}
	admin = userConfig(adminUser, serverURL, serverCA, "system:masters")
	viewer = userConfig(viewerUser, serverURL, serverCA)
	nobody = userConfig(nobodyUser, serverURL, serverCA)
	writer = userConfig(writerUser, writeURL, serverCA)
	reader = userConfig(viewerUser, writeURL, serverCA)

	readerBinding(ctx, rbacv1.Subject{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: viewerUser})
	Expect(env.Client.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: writerRole},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: writerRole},
		Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: writerUser}},
	})).To(Succeed())

	for _, config := range []*rest.Config{admin, reader} {
		Eventually(ctx, func() int {
			code, _ := tryGet(ctx, config, libraryGroupVersion+"/incidentreports", "")

			return code
		}).Should(Equal(http.StatusOK), config.Host)
	}

	// The library keeps a refusal for 10 seconds, so the binding of the writer must work before the first spec. A dry
	// run writes nothing.
	Eventually(ctx, func() int {
		code, _, _ := createReport(ctx, writer, newReport("node-ready"), map[string]string{"dryRun": metav1.DryRunAll})

		return code
	}).Should(Equal(http.StatusCreated))
})

// grantServerRights adds the user of the library, and gives it the rights that the chart gives to the service account
// of the library: system:auth-delegator, and extension-apiserver-authentication-reader in kube-system. It also adds
// the ClusterRoles of the readers and of the writers of the chart. It returns the kubeconfig file of the user, in dir.
func grantServerRights(ctx context.Context, dir string) string {
	GinkgoHelper()

	user, err := env.AddUser(serverUser)
	Expect(err).NotTo(HaveOccurred())

	subjects := []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: serverUser}}
	Expect(env.Client.Create(ctx, &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "library-auth-delegator"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "system:auth-delegator"},
		Subjects:   subjects,
	})).To(Succeed())
	Expect(env.Client.Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "library-auth-reader", Namespace: metav1.NamespaceSystem},
		RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role",
			Name: "extension-apiserver-authentication-reader"},
		Subjects: subjects,
	})).To(Succeed())
	Expect(env.Client.Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: readerRole},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{library.GroupName}, Resources: []string{"incidentreports"},
			Verbs: []string{"get", "list"}}},
	})).To(Succeed())
	Expect(env.Client.Create(ctx, &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{Name: writerRole},
		Rules: []rbacv1.PolicyRule{{APIGroups: []string{library.GroupName}, Resources: []string{"incidentreports"},
			Verbs: []string{"create"}}},
	})).To(Succeed())

	kubeconfig, err := user.KubeConfig()
	Expect(err).NotTo(HaveOccurred())

	path := filepath.Join(dir, "library.kubeconfig")
	Expect(os.WriteFile(path, kubeconfig, 0o600)).To(Succeed())

	return path
}

// startLibrary starts the library on a free port of 127.0.0.1, with the options of the command and the store of the
// reports. It makes its server certificate in certDir, or uses the certificate there. The clock of the library is at
// now. The library stops after the suite. startLibrary returns the URL of the library.
func startLibrary(kubeconfig, certDir string, reports *store.Memory) string {
	GinkgoHelper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	opts := options.NewServerRunOptions()
	opts.RecommendedOptions.SecureServing.Listener = listener
	opts.RecommendedOptions.SecureServing.BindAddress = netutils.ParseIPSloppy("127.0.0.1")
	opts.RecommendedOptions.SecureServing.ServerCert.CertDirectory = certDir
	opts.RecommendedOptions.Authentication.RemoteKubeConfigFile = kubeconfig
	opts.RecommendedOptions.Authorization.RemoteKubeConfigFile = kubeconfig

	completed, err := opts.Complete(context.Background())
	Expect(err).NotTo(HaveOccurred())
	Expect(completed.Validate()).To(BeEmpty())

	config, err := NewConfig(completed)
	Expect(err).NotTo(HaveOccurred())

	config.ExtraConfig.Store = reports
	config.ExtraConfig.Clock = testingclock.NewFakePassiveClock(now)

	server, err := config.Complete().New()
	Expect(err).NotTo(HaveOccurred())

	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() {
		defer GinkgoRecover()

		done <- server.PrepareRun().RunWithContext(ctx)
	}()

	DeferCleanup(func() {
		stop()
		Eventually(done).WithTimeout(time.Minute).Should(Receive(BeNil()))
	})

	return "https://" + listener.Addr().String()
}

// userConfig adds a user with a client certificate of the API server of envtest, in the groups, and returns its client
// configuration of the library.
func userConfig(name, serverURL string, serverCA []byte, groups ...string) *rest.Config {
	GinkgoHelper()

	user, err := env.AddUser(name, groups...)
	Expect(err).NotTo(HaveOccurred())

	config := rest.CopyConfig(user.Config())
	config.Host = serverURL
	config.CAData = serverCA
	config.CAFile = ""
	config.Timeout = 10 * time.Second

	return config
}

// readerBinding binds readerRole to the subject, and deletes the binding after the suite or the spec.
func readerBinding(ctx context.Context, subject rbacv1.Subject) {
	GinkgoHelper()

	binding := &rbacv1.ClusterRoleBinding{
		ObjectMeta: metav1.ObjectMeta{GenerateName: readerRole + "-"},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: readerRole},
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
