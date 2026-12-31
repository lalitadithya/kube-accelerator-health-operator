package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestController runs the specs of the drain controller.
func TestController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Controller Suite")
}

// serviceAccount is the ServiceAccount of the controller in the chart.
const serviceAccount = "drainer-controller"

var (
	// env is the API server that the specs share.
	env *testenv.Environment
	// controllerConfig is the configuration of the ServiceAccount of the controller, with the RBAC of the chart.
	controllerConfig *rest.Config
	// controllerClientset is the clientset of the ServiceAccount of the controller.
	controllerClientset kubernetes.Interface
)

// The waits of an Eventually of the specs.
const (
	// eventuallyTimeout is the longest wait of an Eventually, also with a context, which has no default timeout.
	eventuallyTimeout = 30 * time.Second
	// pollingInterval is the time between two tries of an Eventually.
	pollingInterval = 50 * time.Millisecond
)

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(eventuallyTimeout)
	SetDefaultEventuallyPollingInterval(pollingInterval)
	SetDefaultConsistentlyDuration(2 * time.Second)
	SetDefaultConsistentlyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(env.InstallRBAC(context.Background())).To(Succeed())

	controllerConfig, err = env.ControllerConfig(serviceAccount)
	Expect(err).NotTo(HaveOccurred())

	controllerClientset, err = kubernetes.NewForConfig(controllerConfig)
	Expect(err).NotTo(HaveOccurred())

	createNamedNamespace(context.Background(), requestNamespace)
	createNamedNamespace(context.Background(), testNamespace)
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
