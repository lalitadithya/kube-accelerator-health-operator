//go:build e2e

package quarantine

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestQuarantine runs the specs of the quarantine suite.
func TestQuarantine(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Quarantine end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
