//go:build e2e

package lifecycle

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestLifecycle runs the specs of the lifecycle suite.
func TestLifecycle(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Lifecycle end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
