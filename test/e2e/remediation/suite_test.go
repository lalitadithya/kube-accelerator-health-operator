//go:build e2e

// Package remediation holds the end-to-end tests of the remediation stage. They port the end-to-end tests of
// fault-remediation of NVSentinel, and its GPU reset test.
package remediation

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

func TestRemediation(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "Remediation end-to-end suite")
}

// The specs share the policies of the pipeline, as the tests of NVSentinel share the configuration that Tilt deploys.
// A spec that needs another rule adds a policy of its own.
var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)
	f.UsePolicies(ctx, pipelineControllers, pipelinePolicies()...)
})
