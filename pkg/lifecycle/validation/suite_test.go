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
	// informers is the informer cache that the passes read, as the validation controller reads the cache of its
	// manager. It holds the index of the ValidationRequests by node, which SetupWithManager registers in the
	// lifecycle binary. It is also the cache of the test resources of the passes: each spec runs its tests in a
	// namespace of its own.
	informers cache.Cache
	// cached is the client of the passes: it reads the cache, and writes to the API server, as the client of the
	// manager does.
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

	// The CRD of the test runner of the suite, as the suite of the lifecycle-manager of NVSentinel installs the CRD of
	// its TestJob from testdata/crds.
	_, err = envtest.InstallCRDs(env.Config, envtest.CRDInstallOptions{
		Scheme: env.Scheme,
		CRDs:   []*apiextensionsv1.CustomResourceDefinition{testRunCRD()},
	})
	Expect(err).NotTo(HaveOccurred())

	informers, err = cache.New(env.Config, cache.Options{Scheme: env.Scheme})
	Expect(err).NotTo(HaveOccurred())

	Expect(stage.IndexValidationRequestsByNode(context.Background(), informers)).To(Succeed())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()

		Expect(informers.Start(ctx)).To(Succeed())
	}()

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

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
