package app_test

import (
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	apiservertesting "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/testing"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
)

// The history mode with MongoDB: the Incidents are custom resources, and the apiserver serves only the reports.
var _ = Describe("The apiserver in the history mode with MongoDB", Ordered, func() {
	var (
		full   *fullServer
		admin  *rest.Config
		served client.WithWatch
	)

	BeforeAll(func(ctx SpecContext) {
		full = startFullServer(
			ctx,
			apiservertesting.Options{MongoDB: replicaSet},
			"--incidents-storage=crd",
			"--history-storage=database",
		)

		var err error

		admin, err = full.server.AdminConfig(ctx, env, "apiserver-history-admin")
		Expect(err).NotTo(HaveOccurred())

		served = incidentsClient(admin)
	})

	It("writes the Incident of a report to the kube-apiserver with the apply of the agent, and the IncidentReport to "+
		"MongoDB, which it serves in its own group",
		func(ctx SpecContext) {
			node := newNode(ctx)
			failure := nodeFailure(node.Name)

			Expect(full.report(ctx, node.Name, failure)).To(Succeed())

			expectIncident(ctx, env.Client, node, failure)
			expectReport(ctx, served, node, failure)
			Expect(reportsOf(ctx, env.Client, node.Name, failure)).To(BeEmpty(), "the reports are not custom resources")
		},
	)

	It("lists the IncidentReports, and watches them from the resourceVersion of the list", func(ctx SpecContext) {
		list := &incidentv1alpha1.IncidentReportList{}
		Expect(served.List(ctx, list, client.Limit(incidentreport.MaxListLimit))).To(Succeed())

		watcher := watchReports(ctx, admin, list.ResourceVersion)

		node := newNode(ctx)
		Expect(full.report(ctx, node.Name, nodeFailure(node.Name))).To(Succeed())

		Expect(addedReport(watcher).Spec.Node).To(Equal(node.Name))
	})

	It("serves no Incident and keeps no watch cache of them: its readiness checks only the reads of the database",
		func(ctx SpecContext) {
			_, body := get(ctx, admin, groupVersionPath, "")

			resources := &metav1.APIResourceList{}
			Expect(json.Unmarshal(body, resources)).To(Succeed())
			Expect(resources.APIResources).To(ConsistOf(HaveField("Name", "incidentreports")))

			readyz := func() string {
				_, verbose := tryGet(ctx, admin, "/readyz?verbose", "")

				return string(verbose)
			}

			Eventually(ctx, readyz).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(And(ContainSubstring("[+]storage-database ok"), Not(ContainSubstring("storage-incidents"))))
		},
	)
})
