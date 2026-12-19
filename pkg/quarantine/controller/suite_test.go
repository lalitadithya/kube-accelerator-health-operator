package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

func TestQuarantineController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine Controller Suite")
}

// breakerNamespace is the namespace of the ConfigMaps of the circuit breakers, the namespace of the controller.
const breakerNamespace = "quarantine-test"

var (
	env *testenv.Environment
	// informers is the informer cache of the specs of the Node client. It has the options of the cache of the stage
	// for the labels of these specs. Each stage of a spec has a cache of its own, with the options of the policies of
	// the spec (see startStage).
	informers      cache.Cache
	stopInformers  context.CancelFunc
	informersError = make(chan error, 1)
)

var _ = BeforeSuite(func() {
	// The API server of envtest is slower when the suites of other packages run at the same time.
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	informers, err = cache.New(env.Config, withScheme(CacheOptions(nodeClientKeys())))
	Expect(err).NotTo(HaveOccurred())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())

	go func() {
		informersError <- informers.Start(ctx)
	}()

	Expect(informers.WaitForCacheSync(ctx)).To(BeTrue())

	Expect(env.Client.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: breakerNamespace}})).
		To(Succeed())
})

var _ = AfterSuite(func() {
	if stopInformers != nil {
		stopInformers()
		Expect(<-informersError).To(Succeed())
	}

	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// withScheme returns options, the options of a cache of production, with the scheme of the suite.
func withScheme(options cache.Options) cache.Options {
	options.Scheme = env.Scheme

	return options
}

// nodeClientKeys returns the keys of the Nodes that the cache of the specs of the Node client keeps: the keys of the
// labels of their quarantines. In production, the label sections of the rules give them.
func nodeClientKeys() nodecache.Keys {
	keys := nodecache.NewPruningKeys()
	for _, key := range []string{"example.com/cordon-reason", faultLabelKey, "nvidia.com/network-fault", "label1",
		"existing-key", "recovery-marker", "example.com/quarantined"} {
		keys.AddLabel(key)
	}

	return keys
}
