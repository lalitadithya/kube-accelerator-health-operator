package validation

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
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
	informers ctrlcache.Cache
	// cached is the client of the passes: it reads the cache and writes to the API server, as the manager client does.
	cached client.Client
	// stopInformers stops the informer cache.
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

	informers, err = ctrlcache.New(env.Config, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	Expect(healthcache.Setup(context.Background(), informers, nil)).To(Succeed())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()

		Expect(informers.Start(ctx)).To(Succeed())
	}()

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

	cached, err = client.New(env.Config, client.Options{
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

// cacheOptions returns the options of the cache of the controller-manager, with the scheme and the runner of the suite.
func cacheOptions() ctrlcache.Options {
	options := healthcache.OptionsFor(nodecache.NewPruningKeys(), nil, nil)
	options.Scheme = env.Scheme
	healthcache.AddTestObjects(&options, "", []schema.GroupVersionKind{testRunGVK})

	return options
}
