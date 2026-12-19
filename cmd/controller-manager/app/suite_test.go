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

// TestControllerManager runs the binary of the controller-manager against envtest, as the Deployments of the chart
// run it. Each replica of a spec is a process of its own: controller-runtime refuses two controllers with the same
// name in one process.
func TestControllerManager(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controller Manager Suite")
}

// The package of the binary, and the namespace of the leases.
const (
	controllerManagerPackage = "github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager"
	leaseNamespace           = "default"
)

// The version data that the suite gives to the binary with linker flags, as the Dockerfile does.
const (
	versionPackage = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
	testVersion    = "v0.0.1-test"
	testCommit     = "0123456789abcdef"
)

var (
	// env is the API server of the replicas.
	env *testenv.Environment

	// binary is the controller-manager that the suite builds. kubeconfig is the kubeconfig of its user, who is in the
	// group system:masters.
	binary, kubeconfig string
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

	config, err := user.KubeConfig()
	Expect(err).NotTo(HaveOccurred())

	kubeconfig = filepath.Join(GinkgoT().TempDir(), "kubeconfig")
	Expect(os.WriteFile(kubeconfig, config, 0o600)).To(Succeed())

	// The linker flags of the Dockerfile give the version data to the binary.
	binary, err = gexec.Build(controllerManagerPackage, "-ldflags", "-X "+versionPackage+".version="+testVersion+
		" -X k8s.io/component-base/version.gitCommit="+testCommit)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(gexec.CleanupBuildArtifacts)
})

// replica is a process of the controller-manager, with the ports of its metrics and of its health checks.
type replica struct {
	session     *gexec.Session
	metricsPort int
	healthPort  int
}

// startReplica runs the controller-manager with the flags args, and waits until it is ready. The replica serves its
// metrics and its health checks on free ports of the loopback address. The metrics are plain HTTP, unless args turn
// the secure metrics on. The process stops at the end of the spec.
func startReplica(args ...string) *replica {
	GinkgoHelper()

	r := &replica{metricsPort: freePort(), healthPort: freePort()}
	flags := append([]string{"--kubeconfig=" + kubeconfig, "--metrics-secure=false",
		fmt.Sprintf("--metrics-bind-address=127.0.0.1:%d", r.metricsPort),
		fmt.Sprintf("--health-probe-bind-address=127.0.0.1:%d", r.healthPort)}, args...)

	session, err := gexec.Start(exec.Command(binary, flags...), GinkgoWriter, GinkgoWriter)
	Expect(err).NotTo(HaveOccurred())

	r.session = session
	DeferCleanup(func() {
		session.Kill()
		Eventually(session).WithTimeout(time.Minute).Should(gexec.Exit())
	})

	Eventually(r.ready).WithTimeout(time.Minute).Should(Succeed())

	return r
}

// stop sends SIGTERM to the replica, as the kubelet does at the end of a pod. Then it waits until the process ends
// with the exit code 0.
func (r *replica) stop() {
	GinkgoHelper()

	r.session.Terminate()
	Eventually(r.session).WithTimeout(time.Minute).Should(gexec.Exit(0))
}

// ready returns an error until the readiness check of the replica passes.
func (r *replica) ready() error {
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/readyz", r.healthPort))
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("the readiness check returned %s", resp.Status)
	}

	return nil
}

// metric returns the sum of the samples of the metric name whose labels include label, such as
// controller="incident-ttl". It returns -1 when the replica has no such sample.
func (r *replica) metric(name, label string) (float64, error) {
	resp, err := http.Get(fmt.Sprintf("http://127.0.0.1:%d/metrics", r.metricsPort))
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0, err
	}

	sum, found := 0.0, false

	for line := range strings.SplitSeq(string(body), "\n") {
		if !strings.HasPrefix(line, name+"{") || !strings.Contains(line, label) {
			continue
		}

		fields := strings.Fields(line)

		value, err := strconv.ParseFloat(fields[len(fields)-1], 64)
		if err != nil {
			return 0, fmt.Errorf("the sample %q has no value: %w", line, err)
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
