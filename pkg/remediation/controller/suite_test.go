package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/rest"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestController runs the specs of the remediation controller.
func TestController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Remediation Controller Suite")
}

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "remediation-controller"

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// controllerConfig is the configuration of the ServiceAccount of the controller, with the RBAC of the chart.
	controllerConfig *rest.Config
	// suiteCache is the cache of the Incidents and the Nodes of the reconciles, with the options of production.
	suiteCache ctrlcache.Cache
	// stopCache stops suiteCache.
	stopCache context.CancelFunc
)

var _ = BeforeSuite(func(ctx SpecContext) {
	ctrllog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(10 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	SetDefaultConsistentlyDuration(time.Second)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)
	EnforceDefaultTimeoutsWhenUsingContexts()

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(env.InstallRBAC(ctx)).To(Succeed())

	controllerConfig, err = env.ControllerConfig(serviceAccount)
	Expect(err).NotTo(HaveOccurred())

	options := healthcache.OptionsFor(healthcache.NewPruningKeys(), nil, nil)
	options.Scheme = env.Scheme
	suiteCache, err = ctrlcache.New(env.ManagerConfig, options)
	Expect(err).NotTo(HaveOccurred())

	for _, kind := range []client.Object{&incidentv1alpha1.Incident{}, &corev1.Node{}} {
		_, err = suiteCache.GetInformer(ctx, kind)
		Expect(err).NotTo(HaveOccurred())
	}

	var cacheCtx context.Context

	cacheCtx, stopCache = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()

		Expect(suiteCache.Start(cacheCtx)).To(Succeed())
	}()

	Expect(suiteCache.WaitForCacheSync(ctx)).To(BeTrue())
})

var _ = AfterSuite(func() {
	if stopCache != nil {
		stopCache()
	}

	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
