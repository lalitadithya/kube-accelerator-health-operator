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

	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/nodecache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestQuarantineController runs the specs of the package.
func TestQuarantineController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine Controller Suite")
}

// breakerNamespace is the namespace of the ConfigMaps of the circuit breakers, the namespace of the controller.
const breakerNamespace = "quarantine-test"

var (
	// env is the envtest environment of the suite.
	env *testenv.Environment
	// informers is the cache of the specs of the Node client, with the label keys of nodeClientKeys.
	informers cache.Cache
	// stopInformers stops informers.
	stopInformers context.CancelFunc
	// informersError receives the error of informers when it stops.
	informersError = make(chan error, 1)
)

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	informers, err = cache.New(env.Config, withScheme(healthcache.OptionsFor(nodeClientKeys(), nil)))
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

// nodeClientKeys returns the label keys of the quarantines of the specs of the Node client, which the cache keeps.
func nodeClientKeys() nodecache.Keys {
	keys := nodecache.NewPruningKeys()
	for _, key := range []string{"example.com/cordon-reason", faultLabelKey, "nvidia.com/network-fault", "label1",
		"existing-key", "recovery-marker", "example.com/quarantined"} {
		keys.AddLabel(key)
	}

	return keys
}
