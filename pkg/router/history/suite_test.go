package history

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"

	librarytesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/library/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/store"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestHistory runs the specs of the history of the router. The suite runs the library in process, with the API server
// of envtest for its authentication and its authorization. The Senders of the specs send their reports to the library
// directly: envtest has no aggregator. The end-to-end tests in test/e2e/router send them through the kube-apiserver.
func TestHistory(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Router History Suite")
}

var (
	// env is the API server that the library delegates to.
	env *testenv.Environment

	// reports is the store of the library. The specs read the reports in it.
	reports *store.Memory

	// writer is the client configuration of the library for the user of the router. The user has a binding to the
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

	kubeconfig, err := librarytesting.AddServerUser(ctx, env, certDir)
	Expect(err).NotTo(HaveOccurred())

	reports = store.NewMemory()

	library, err := librarytesting.StartTestServer(ctx, kubeconfig, certDir, reports, clock.RealClock{})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(library.Stop)

	writer, err = library.WriterConfig(ctx, env, "router")
	Expect(err).NotTo(HaveOccurred())
})
