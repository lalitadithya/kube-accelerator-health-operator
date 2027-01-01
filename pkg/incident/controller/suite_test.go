package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/pipelinepolicy"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestIncidentController runs the specs of the incident controller.
func TestIncidentController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Incident Controller Suite")
}

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "incident-controller"

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// informers is the informer cache that the reconciles read, as the controller reads the cache of its manager.
	informers ctrlcache.Cache
	// cached is the client of the reconciles, which reads informers and writes to the API server.
	cached client.WithWatch
	// stopInformers stops the informer cache.
	stopInformers context.CancelFunc
)

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(20 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	SetDefaultConsistentlyDuration(time.Second)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(env.InstallRBAC(context.Background())).To(Succeed())

	informers, err = ctrlcache.New(env.ManagerConfig, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())
	Expect(healthcache.Setup(ctx, informers, nil)).Error().NotTo(HaveOccurred())

	go func() {
		defer GinkgoRecover()

		Expect(informers.Start(ctx)).To(Succeed())
	}()

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

	controllerConfig, err := env.ControllerConfig(serviceAccount)
	Expect(err).NotTo(HaveOccurred())

	cached, err = client.NewWithWatch(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: informers},
	})
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if stopInformers != nil {
		stopInformers()
	}

	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// cacheOptions returns the options of the cache of the controller-manager with no policy, with the scheme of the suite.
func cacheOptions() ctrlcache.Options {
	options := healthcache.OptionsFor(healthcache.NodeKeys(&pipelinepolicy.Policies{}), nil, nil)
	options.Scheme = env.Scheme

	return options
}
