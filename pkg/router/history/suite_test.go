package history

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"

	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/store"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestHistory runs the specs of the history of the router. The suite runs the apiserver in process, with the API server
// of envtest for its authentication and its authorization. The Senders of the specs send their reports to the apiserver
// directly: envtest has no aggregator. The end-to-end tests in test/e2e/router send them through the kube-apiserver.
func TestHistory(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Router History Suite")
}

var (
	// env is the API server that the apiserver delegates to.
	env *testenv.Environment

	// reports is the store of the apiserver. The specs read the reports in it.
	reports *store.Memory

	// writer is the client configuration of the apiserver for the user of the router. The user has a binding to the
	// ClusterRole of the writers, as the service account of the router has in the chart.
	writer *rest.Config
)

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	certDir := GinkgoT().TempDir()

	kubeconfig, err := apiservertesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	reports = store.NewMemory()

	testServer, err := apiservertesting.StartTestServer(ctx, kubeconfig, certDir, reports, clock.RealClock{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(testServer.Stop)

	writer, err = testServer.WriterConfig(ctx, env, "router")
	Expect(err).NotTo(HaveOccurred())
})
