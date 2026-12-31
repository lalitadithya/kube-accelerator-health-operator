package controller

import (
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/klog/v2"
	ctrllog "sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestNewNode runs the specs of the newnode reconciler, and of the gate reconciler, which needs its requests.
func TestNewNode(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "New Node Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func(ctx SpecContext) {
	ctrllog.SetLogger(GinkgoLogr)
	klog.SetLogger(GinkgoLogr)
	SetDefaultEventuallyPollingInterval(20 * time.Millisecond)
	SetDefaultConsistentlyPollingInterval(50 * time.Millisecond)
	EnforceDefaultTimeoutsWhenUsingContexts()

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
	Expect(env.InstallRBAC(ctx)).To(Succeed())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
