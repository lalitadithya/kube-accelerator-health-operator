package service

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"k8s.io/utils/clock"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	librarytesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/library/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/library/store"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestService(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Router Service Suite")
}

var (
	// env is the API server of the suite. The router writes with a client of the API server, with no cache.
	env *testenv.Environment

	// reports is the store of the library of the suite, which runs in process. The history of the specs sends its
	// reports to the library directly: envtest has no aggregator.
	reports *store.Memory

	// historyConfig is the client configuration of the library for the user of the router. The user has a binding to
	// the ClusterRole of the writers, as the service account of the router has in the chart.
	historyConfig *rest.Config
)

var _ = BeforeSuite(func(ctx SpecContext) {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(20 * time.Second)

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

	historyConfig, err = library.WriterConfig(ctx, env, "router")
	Expect(err).NotTo(HaveOccurred())
})
