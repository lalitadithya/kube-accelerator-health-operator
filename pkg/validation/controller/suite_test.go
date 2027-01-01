package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	rbacv1 "k8s.io/api/rbac/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	healthcache "github.com/lalitadithya/kube-accelerator-health-operator/pkg/cache"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// TestValidation runs the specs of the validation controller.
func TestValidation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Validation Controller Suite")
}

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "validation-controller"

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// informers is the informer cache of the reconciles, with the cache options and the node index of the controller.
	informers ctrlcache.Cache
	// cached is the client of the reconciles: it reads the cache and writes to the API server, as the manager client does.
	cached client.Client
	// controllerConfig is the configuration of the ServiceAccount of the controller, with the RBAC of the chart.
	controllerConfig *rest.Config
	// apiReader reads the API server, as the live reader of the controller does, with the RBAC of the controller.
	apiReader client.Reader
	// stopInformers stops the informer cache.
	stopInformers context.CancelFunc
)

var _ = BeforeSuite(func(ctx SpecContext) {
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

	testRunRules := &rbacv1.ClusterRole{
		ObjectMeta: metav1.ObjectMeta{
			Name: "test-run-runner",
			Labels: map[string]string{
				incidentv1alpha1.AggregateToValidationLabel: incidentv1alpha1.AggregateToValidationLabelValue,
			},
		},
		Rules: []rbacv1.PolicyRule{{
			APIGroups: []string{testRunGVK.Group},
			Resources: []string{testRunResource},
			Verbs:     []string{"list", "watch", "create", "delete", "patch"},
		}},
	}
	Expect(env.Client.Create(ctx, testRunRules)).To(Succeed())
	Expect(env.InstallRBAC(ctx)).To(Succeed())

	informers, err = ctrlcache.New(env.ManagerConfig, cacheOptions())
	Expect(err).NotTo(HaveOccurred())

	Expect(healthcache.Setup(context.Background(), informers, nil)).Error().NotTo(HaveOccurred())

	var informersCtx context.Context

	informersCtx, stopInformers = context.WithCancel(context.Background())

	go func() {
		defer GinkgoRecover()

		Expect(informers.Start(informersCtx)).To(Succeed())
	}()

	Expect(informers.WaitForCacheSync(informersCtx)).To(BeTrue())

	controllerConfig, err = env.ControllerConfig(serviceAccount)
	Expect(err).NotTo(HaveOccurred())

	cached, err = client.New(controllerConfig, client.Options{
		Scheme: env.Scheme,
		Cache:  &client.CacheOptions{Reader: informers},
	})
	Expect(err).NotTo(HaveOccurred())

	apiReader, err = client.New(controllerConfig, client.Options{Scheme: env.Scheme})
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
	options := healthcache.OptionsFor(healthcache.NewPruningKeys(), nil, nil)
	options.Scheme = env.Scheme
	healthcache.AddTestObjects(&options, sharedtypes.ReleaseNamespace, []schema.GroupVersionKind{testRunGVK})

	return options
}
