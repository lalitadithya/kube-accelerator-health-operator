//go:build e2e

package remediation

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestRemediation runs the specs of the remediation suite.
func TestRemediation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Remediation end-to-end suite")
}

var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
	f.InstallCRD(ctx, gpuRunnerGVK)
	f.AllowValidation(ctx, gpuRunnerGVK)
	f.UsePolicies(ctx, pipelinePolicies()...)
})
