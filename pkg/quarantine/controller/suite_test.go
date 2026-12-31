package controller

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// TestQuarantineController runs the specs of the package.
func TestQuarantineController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine Controller Suite")
}

// breakerNamespace is the namespace of the ConfigMaps of the circuit breakers, the namespace of the controller.
const breakerNamespace = sharedtypes.ReleaseNamespace

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "quarantine-controller"

var (
	// env is the envtest environment of the suite.
	env *testenv.Environment
	// controllerConfig is the configuration of the ServiceAccount of the controller, with the RBAC of the chart.
	controllerConfig *rest.Config
)

var _ = BeforeSuite(func(ctx SpecContext) {
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(env.InstallRBAC(ctx)).To(Succeed())

	controllerConfig, err = env.ControllerConfig(serviceAccount)
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})

// withScheme returns options, the options of a cache of production, with the scheme of the suite.
func withScheme(options ctrlcache.Options) ctrlcache.Options {
	options.Scheme = env.Scheme

	return options
}
