//go:build e2e

package controllermanager

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestControllerManager runs the end-to-end specs of the controller-manager.
func TestControllerManager(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Controller manager end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	f, err = framework.New(ctx)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(f.Incidents.Close)

	Expect(f.Check(ctx)).To(Succeed())
})
