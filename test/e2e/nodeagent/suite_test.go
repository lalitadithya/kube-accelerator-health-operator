//go:build e2e

package nodeagent

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestNodeAgent runs the specs of the node-agent suite.
func TestNodeAgent(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node-agent end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
})
