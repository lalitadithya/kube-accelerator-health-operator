package app_test

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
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
	// leaseNamespace is the namespace of the leases.
	leaseNamespace = "default"
)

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

	// kubeconfig is the kubeconfig file of the user of the suite, in system:masters.
	kubeconfig string
)

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	user, err := env.AddUser("controller-manager", "system:masters")
	Expect(err).NotTo(HaveOccurred())

	kubeconfigData, err := user.KubeConfig()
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

// startReplica starts a replica with args, plain metrics and the suite credentials, and waits until it is ready.
func startReplica(args ...string) *replica {
	GinkgoHelper()

	return startReplicaAs(kubeconfig, args...)
}

// startReplicaAs runs the controller-manager as startReplica does, with the credentials of kubeconfigFile.
func startReplicaAs(kubeconfigFile string, args ...string) *replica {
	GinkgoHelper()

	started := &replica{metricsPort: freePort(), healthPort: freePort()}
	flags := append(
		[]string{
			"--kubeconfig=" + kubeconfigFile,
			"--metrics-secure=false",
			"--use-service-account-credentials=false",
			fmt.Sprintf("--metrics-bind-address=127.0.0.1:%d", started.metricsPort),
			fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", started.healthPort),
		},
		args...,
	)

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

// metric returns the sum of the samples of the metric name with label, or -1 when the replica has no such sample.
func (r *replica) metric(name, label string) (float64, error) {
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", r.metricsPort))
	if err != nil {
		return 0, fmt.Errorf("failed to get the metrics: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, fmt.Errorf("failed to read the metrics: %w", err)
	}

	sum, found := 0.0, false

	for line := range strings.SplitSeq(string(body), "\n") {
		if !strings.HasPrefix(line, name+"{") || !strings.Contains(line, label) {
			continue
		}

		fields := strings.Fields(line)

		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			return 0, fmt.Errorf("failed to parse the value of the sample %q: %w", line, err)
		}

		sum, found = sum+value, true
	}

	if !found {
		return -1, nil
	}

	return sum, nil
}

// freePort returns a TCP port of the loopback address that no process uses now.
func freePort() int {
	GinkgoHelper()

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())

	port := listener.Addr().(*net.TCPAddr).Port
	Expect(listener.Close()).To(Succeed())

	return port
}
