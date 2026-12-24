//go:build e2e

package apiserver

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// f is the framework of the specs. BeforeSuite connects it to the cluster.
var f *framework.Framework

// TestAPIServer runs the end-to-end specs of the apiserver.
func TestAPIServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API server end-to-end suite")
}

// The suite does not call framework.Setup: the apiserver reads no policy, so no controller must start again.
var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	f, err = framework.New(ctx)
	Expect(err).NotTo(HaveOccurred(), framework.EnvironmentHint)
	DeferCleanup(f.Incidents.Close)

	_, err = f.Clientset.AppsV1().
		Deployments(framework.Namespace).
		Get(ctx, apiserverDeployment, getOptions)
	Expect(err).NotTo(HaveOccurred(), framework.EnvironmentHint)

	if f.IncidentsFromAPIServer {
		Expect(f.WaitForAPIService(ctx)).To(Succeed(), framework.EnvironmentHint)
	}
})
