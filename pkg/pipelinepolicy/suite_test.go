package pipelinepolicy

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/testenv"
)

// TestPipelinePolicy runs the specs of the package on an API server with the CRDs of the chart. Load reads the
// PipelinePolicies of the API server, so the specs create their policies there, and delete them after the spec.
func TestPipelinePolicy(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Pipeline Policy Suite")
}

// env is the API server of the suite.
var env *testenv.Environment

var _ = BeforeSuite(func() {
	var err error

	env, err = testenv.Start()
	Expect(err).NotTo(HaveOccurred())
})

var _ = AfterSuite(func() {
	if env != nil {
		Expect(env.Stop()).To(Succeed())
	}
})
