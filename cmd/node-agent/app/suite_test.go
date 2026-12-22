package app_test

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"github.com/onsi/gomega/gexec"
)

// TestNodeAgent runs the specs of the binary of the node-agent, as the chart runs it.
func TestNodeAgent(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Node Agent Suite")
}

// nodeAgentPackage is the package of the binary.
const nodeAgentPackage = "github.com/lalitadithya/kube-accelerator-health-operator/cmd/node-agent"

// binary is the built node-agent.
var binary string

var _ = BeforeSuite(func() {
	var err error

	binary, err = gexec.Build(nodeAgentPackage)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(gexec.CleanupBuildArtifacts)
})
