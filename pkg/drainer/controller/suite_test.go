package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestController runs the specs of the drain controller.
func TestController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Controller Suite")
}

var (
	// env is the API server that the specs share.
	env *testenv.Environment
	// incidentCache is the Incident cache of the drainers of the specs, with the transform of production.
	incidentCache cache.Cache
	// stopCache stops incidentCache.
	stopCache context.CancelFunc
)

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)
	SetDefaultConsistentlyDuration(2 * time.Second)
	SetDefaultConsistentlyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	options := healthcache.DrainerView(nodecache.NewPruningKeys(), nil)
	options.Scheme = env.Scheme
	incidentCache, err = cache.New(env.Config, options)
	Expect(err).NotTo(HaveOccurred())

	_, err = incidentCache.GetInformer(ctx, &v1alpha1.Incident{})
	Expect(err).NotTo(HaveOccurred())

	var cacheCtx context.Context

	cacheCtx, stopCache = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()
		Expect(incidentCache.Start(cacheCtx)).To(Succeed())
	}()

	Expect(incidentCache.WaitForCacheSync(ctx)).To(BeTrue())
})

var _ = AfterSuite(func() {
	if stopCache != nil {
		stopCache()
	}

	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
