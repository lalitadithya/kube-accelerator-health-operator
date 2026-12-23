package validation

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestValidation runs the specs of the validation controller.
func TestValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Validation Controller Suite")
}

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// informers is the informer cache of the passes, with the cache options and the node index of the controller.
	informers cache.Cache
	// testObjects is the cache of the test resources in each namespace: each spec has its own test namespace.
	testObjects cache.Cache
	// cached is the client of the passes: it reads the cache and writes to the API server, as the manager client does.
	cached client.Client
	// stopInformers stops the informer caches.
	stopInformers context.CancelFunc
)

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	klog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	SetDefaultConsistentlyDuration(time.Second)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	_, err = envtest.InstallCRDs(env.Config, envtest.CRDInstallOptions{
		Scheme: env.Scheme,
		CRDs:   []*apiextensionsv1.CustomResourceDefinition{testRunCRD()},
	})
	Expect(err).NotTo(HaveOccurred())

	informers, err = cache.New(env.Config, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	Expect(healthcache.Setup(context.Background(), informers, nil)).To(Succeed())

	testObjects, err = cache.New(env.Config, cache.Options{Scheme: env.Scheme,
		DefaultTransform: cache.TransformStripManagedFields()})
	Expect(err).NotTo(HaveOccurred())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())

	for _, c := range []cache.Cache{informers, testObjects} {
		go func() {
			defer GinkgoRecover()

			Expect(c.Start(ctx)).To(Succeed())
		}()

		Expect(c.WaitForCacheSync(ctx)).To(BeTrue())
	}

	cached, err = client.New(env.Config, client.Options{Scheme: env.Scheme, Cache: &client.CacheOptions{Reader: informers}})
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

// cacheOptions returns the options of the cache of the controller-manager, with the scheme of the suite.
func cacheOptions() cache.Options {
	options := healthcache.OptionsFor(nodecache.NewPruningKeys(), nil, nil)
	options.Scheme = env.Scheme

	return options
}
