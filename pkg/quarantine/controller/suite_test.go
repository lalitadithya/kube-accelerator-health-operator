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
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"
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
	// informers is a running informer cache of the API server, with the transforms and the index of the manager of
	// the controller. The specs give it to the Reconciler as the cache of the manager.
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

	informers, err = cache.New(env.Config, managerCacheOptions())
	Expect(err).NotTo(HaveOccurred())

	var ctx context.Context

	ctx, stopInformers = context.WithCancel(context.Background())
	Expect(stage.IndexValidationRequestsByNode(ctx, informers)).To(Succeed())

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

// managerCacheOptions returns the options of the cache of the manager of the quarantine controller (NewConfig of
// cmd/quarantine/app): no managed fields, and the transform of the Nodes.
func managerCacheOptions() cache.Options {
	return cache.Options{
		Scheme:           env.Scheme,
		DefaultTransform: cache.TransformStripManagedFields(),
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Node{}: {Transform: TransformNode},
		},
	}
}
