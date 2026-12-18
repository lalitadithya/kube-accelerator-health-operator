package nodeconditions

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestNodeConditions(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Condition Controller Suite")
}

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// informers is the informer cache that the passes read, as the controller reads the cache of its manager.
	informers cache.Cache
	// cached is the client of the passes: it reads the cache, and writes to the API server, as the client of the
	// manager does. A spec can wrap it in an interceptor.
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

	informers, err = cache.New(env.Config, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()

		Expect(informers.Start(ctx)).To(Succeed())
	}()

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

	cached, err = client.NewWithWatch(env.Config, client.Options{Scheme: env.Scheme,
		Cache: &client.CacheOptions{Reader: informers}})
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

// cacheOptions are the options of the cache of the manager of the controller in the controller-manager: the Nodes keep
// only what the controller reads.
func cacheOptions() cache.Options {
	return cache.Options{
		Scheme:           env.Scheme,
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject:         map[client.Object]cache.ByObject{&corev1.Node{}: {Transform: TransformNode}},
	}
}
