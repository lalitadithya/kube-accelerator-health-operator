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

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/lifecycle"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Validation Controller Suite")
}

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// informers is the informer cache that the passes read, with the options of the cache of the manager of the
	// lifecycle controller. It holds the index of the requests by node, which SetupWithManager registers in the
	// controller-manager.
	informers cache.Cache
	// testObjects is the cache of the test resources, with the options of the cache of the test resources of the
	// lifecycle controller. It watches each namespace: each spec has its own test namespace.
	testObjects cache.Cache
	// cached is the client of the passes: it reads the cache, and writes to the API server, as the client of the
	// manager does.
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

	// Install the CRD of the test runner of the suite, as the suite of the lifecycle-manager installs the CRD of its
	// TestJob from testdata/crds.
	_, err = envtest.InstallCRDs(env.Config, envtest.CRDInstallOptions{
		Scheme: env.Scheme,
		CRDs:   []*apiextensionsv1.CustomResourceDefinition{testRunCRD()},
	})
	Expect(err).NotTo(HaveOccurred())

	options := lifecycle.CacheOptions()
	options.Scheme = env.Scheme
	informers, err = cache.New(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	Expect(stage.IndexValidationRequestsByNode(context.Background(), informers)).To(Succeed())

	testOptions := lifecycle.TestCacheOptions("")
	testOptions.Scheme = env.Scheme
	testObjects, err = cache.New(env.Config, testOptions)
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
