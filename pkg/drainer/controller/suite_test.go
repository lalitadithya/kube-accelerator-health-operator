package controller

import (
	"context"
	"testing"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestController runs the specs of the drain controller.
func TestController(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Drainer Controller Suite")
}

// env is the API server that the specs share.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	SetDefaultEventuallyTimeout(30 * time.Second)
	SetDefaultEventuallyPollingInterval(50 * time.Millisecond)
	SetDefaultConsistentlyDuration(2 * time.Second)
	SetDefaultConsistentlyPollingInterval(100 * time.Millisecond)

	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())

	createNamedNamespace(context.Background(), requestNamespace)
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
