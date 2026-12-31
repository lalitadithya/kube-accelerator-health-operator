package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestPodDeviceMapper runs the specs of the pod device mapper against envtest, with a kubelet of each spec.
func TestPodDeviceMapper(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pod Device Mapper Suite")
}

var (
	// env is the API server of the suite.
	env *testenv.Environment
	// chartUser is the configuration of the ServiceAccount of the node-agent, with the RBAC of the chart.
	chartUser *rest.Config
)

var _ = BeforeSuite(func() {
	ctrllog.SetLogger(GinkgoLogr)
	klog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyTimeout(20 * time.Second)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	SetDefaultConsistentlyDuration(500 * time.Millisecond)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(env.Stop)

	chartUser, err = env.InstallNodeAgentRBAC(context.Background())
	Expect(err).NotTo(HaveOccurred())
})
