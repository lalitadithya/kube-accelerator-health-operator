package app_test

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// TestControllerManager runs the specs of the binary of the controller-manager against envtest, as the chart runs it.
func TestControllerManager(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controller Manager Suite")
}

// The package of the binary, and the namespace of the leases.
const (
	// controllerManagerPackage is the package of the binary.
	controllerManagerPackage = "github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager"
	// leaseNamespace is the namespace of the leases: the namespace of the release of the chart.
	leaseNamespace = sharedtypes.ReleaseNamespace
)

// chartFlags are the flags of each start: the ServiceAccounts and the namespace of the release, as the chart sets them.
var chartFlags = []string{
	"--service-account-namespace=" + sharedtypes.ReleaseNamespace,
	"--leader-elect-resource-namespace=" + sharedtypes.ReleaseNamespace,
	"--test-namespace=" + sharedtypes.ReleaseNamespace,
	"--log-collector-namespace=" + sharedtypes.ReleaseNamespace,
	"--drain-request-namespace=" + sharedtypes.ReleaseNamespace,
}

// The version data that the suite gives to the binary with linker flags, as the Dockerfile does.
const (
	// versionPackage is the package of the version of the product.
	versionPackage = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
	// testVersion is the version of the binary.
	testVersion = "v0.0.1-test"
	// testCommit is the commit of the binary.
	testCommit = "0123456789abcdef"
)

var (
	// env is the API server of the replicas.
	env *testenv.Environment

	// binary is the built controller-manager.
	binary string

	// kubeconfig is the kubeconfig file of the ServiceAccount of the controller-manager, with the RBAC of the chart.
	kubeconfig string
)

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)
	Expect(env.InstallRBAC(ctx)).To(Succeed())

	kubeconfigData, err := clientcmd.Write(clientcmdapi.Config{
		Clusters: map[string]*clientcmdapi.Cluster{
			"envtest": {Server: env.ManagerConfig.Host, CertificateAuthorityData: env.ManagerConfig.CAData},
		},
		AuthInfos: map[string]*clientcmdapi.AuthInfo{
			"controller-manager": {Token: env.ManagerConfig.BearerToken},
		},
		Contexts: map[string]*clientcmdapi.Context{
			"envtest": {Cluster: "envtest", AuthInfo: "controller-manager"},
		},
		CurrentContext: "envtest",
	})
	Expect(err).NotTo(HaveOccurred())

	kubeconfig = filepath.Join(GinkgoT().TempDir(), "kubeconfig")
	Expect(os.WriteFile(kubeconfig, kubeconfigData, 0o600)).To(Succeed())

	ldflags := "-X " + versionPackage + ".version=" + testVersion +
		" -X k8s.io/component-base/version.gitCommit=" + testCommit

	binary, err = gexec.Build(controllerManagerPackage, "-ldflags", ldflags)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(gexec.CleanupBuildArtifacts)
})

// replica is a process of the controller-manager, with the ports of its metrics and of its health checks.
type replica struct {
	// session is the process of the replica.
	session *gexec.Session
	// metricsPort is the port of the metrics endpoint.
	metricsPort int
	// healthPort is the port of the health checks.
	healthPort int
}

// startReplica starts a replica with args, plain metrics and the RBAC of the chart, and waits until it is ready.
func startReplica(args ...string) *replica {
	GinkgoHelper()

	metricsPort, healthPort := freePorts()
	started := &replica{metricsPort: metricsPort, healthPort: healthPort}
	flags := append(
		[]string{
			"--kubeconfig=" + kubeconfig,
			"--metrics-secure=false",
			fmt.Sprintf("--metrics-bind-address=127.0.0.1:%d", started.metricsPort),
			fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", started.healthPort),
		},
		chartFlags...,
	)
	flags = append(flags, args...)

	session, err := gexec.Start(exec.Command(binary, flags...), GinkgoWriter, GinkgoWriter)
	Expect(err).NotTo(HaveOccurred())

	started.session = session

	DeferCleanup(func() {
		session.Kill()
		Eventually(session).
			WithTimeout(time.Minute).
			Should(gexec.Exit())
	})

	Eventually(started.ready).
		WithTimeout(time.Minute).
		Should(Succeed())

	return started
}

// stop sends SIGTERM to the replica, as the kubelet does, and waits until the process ends with the exit code 0.
func (r *replica) stop() {
	GinkgoHelper()

	r.session.Terminate()
	Eventually(r.session).
		WithTimeout(time.Minute).
		Should(gexec.Exit(0))
}

// ready returns an error until the readiness check of the replica passes.
func (r *replica) ready() error {
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/readyz", r.healthPort))
	if err != nil {
		return fmt.Errorf("failed to get the readiness check: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the readiness check returned %s", resp.Status)
	}

	return nil
}

// freePorts returns two different TCP ports of the loopback address that no process uses now.
func freePorts() (int, int) {
	GinkgoHelper()

	first, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	second, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	firstPort := first.Addr().(*net.TCPAddr).Port
	secondPort := second.Addr().(*net.TCPAddr).Port
	Expect(errors.Join(first.Close(), second.Close())).To(Succeed())

	return firstPort, secondPort
}
