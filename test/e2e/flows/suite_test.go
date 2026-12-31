//go:build e2e

package flows

import (
	"slices"
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the flows. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestFlows runs the end-to-end flows.
func TestFlows(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "End-to-end flows")
}

// The suite installs the stand-in kinds, applies the policies of all the flows, and restarts the processes one time.
var _ = BeforeSuite(func(ctx SpecContext) {
	f = framework.Setup(ctx)

	f.InstallCRD(ctx, f8RunnerGVK)
	f.AllowValidation(ctx, f8RunnerGVK)
	f.InstallCRD(ctx, f9PodGroupGVK)

	f.UsePolicies(ctx, suitePolicies()...)
})

// suitePolicies returns the policies and the ValidationTests of each flow.
func suitePolicies() []client.Object {
	return slices.Concat(
		f1Policies(),
		f2Policies(),
		f3Policies(),
		f4Policies(),
		f5Policies(),
		f6Policies(),
		f7Policies(),
		f8Policies(),
		f9Policies(),
	)
}
