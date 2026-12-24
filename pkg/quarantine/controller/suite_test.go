package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestQuarantineController runs the specs of the package.
func TestQuarantineController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine Controller Suite")
}

// breakerNamespace is the namespace of the ConfigMaps of the circuit breakers, the namespace of the controller.
const breakerNamespace = "quarantine-test"

// env is the envtest environment of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(20 * time.Second)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	namespace := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: breakerNamespace}}
	Expect(env.Client.Create(context.Background(), namespace)).To(Succeed())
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
