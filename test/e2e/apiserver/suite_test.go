//go:build e2e

// Package apiserver holds the end-to-end tests of the IncidentReports of the mode: in the MongoDB mode, the API of the
// apiserver reaches the clients through the kube-apiserver, as an aggregated API; in the CRD mode, the reports are
// custom resources. The specs need no policy and no KWOK node.
package apiserver

import (
	"testing"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

var (
	// f is the framework of the specs. BeforeSuite connects it to the cluster.
	f *framework.Framework

	// reports writes and reads the IncidentReports of the mode through the kube-apiserver.
	reports *reportsClient
)

func TestAPIServer(t *testing.T) {
	RegisterFailHandler(Fail)
	RunSpecs(t, "API server end-to-end suite")
}

// The suite does not call framework.Setup: the apiserver reads no policy, so no controller must start again.
var _ = BeforeSuite(func(ctx SpecContext) {
	var err error

	f, err = framework.New(ctx)
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(f.Incidents.Close)

	_, err = f.Clientset.AppsV1().Deployments(framework.Namespace).Get(ctx, apiserverDeployment, getOptions)
	Expect(err).NotTo(HaveOccurred(), "the Deployment %s/%s of the chart: start the environment with \"make e2e-env\"",
		framework.Namespace, apiserverDeployment)

	// In the MongoDB mode, the client of the reports discovers the API group of the apiserver when the kube-apiserver
	// serves it.
	if f.IncidentsFromAPIServer {
		Expect(f.WaitForAPIService(ctx)).To(Succeed())
	}

	reports = newReportsClient(f.Config)
})
