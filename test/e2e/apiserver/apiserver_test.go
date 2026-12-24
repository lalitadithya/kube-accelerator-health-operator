//go:build e2e

package apiserver

import (
	"encoding/json"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/restmapper"

	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// The users that the specs impersonate.
const (
	// viewerUser has only a binding to the ClusterRole view.
	viewerUser = "e2e-apiserver-viewer"
	// writerUser has only a binding to the writer ClusterRole of the chart.
	writerUser = "e2e-apiserver-writer"
	// nobodyUser has no binding.
	nobodyUser = "e2e-apiserver-nobody"
)

// incidentReportSchema is the name of the OpenAPI schema of an IncidentReport, also in the group of the apiserver.
const incidentReportSchema = "io.x-k8s.node.accelerator-health.v1alpha1.IncidentReport"

var _ = Describe("The IncidentReports of the mode, through the kube-apiserver", func() {
	It("resolves incidents and incidentreports to the group of the mode, as kubectl does: the apiserver in a "+
		"database mode, else the CRD; and serves the schema of IncidentReport that kubectl explain reads",
		func() {
			groupResources, err := restmapper.GetAPIGroupResources(f.Clientset.Discovery())
			if err != nil {
				Expect(groupResources).NotTo(BeEmpty(), "%v", err)
			}

			mapper := restmapper.NewDiscoveryRESTMapper(groupResources)

			for _, name := range []string{"incidents", "incidentreports"} {
				resource, err := mapper.ResourceFor(schema.GroupVersionResource{Resource: name})
				Expect(err).NotTo(HaveOccurred())
				Expect(resource.Group).To(Equal(reportsGroupVersion().Group), name)
			}

			paths, err := f.Clientset.Discovery().
				OpenAPIV3().
				Paths()
			Expect(err).NotTo(HaveOccurred())

			groupPath := "apis/" + reportsGroupVersion().String()
			Expect(paths).To(HaveKey(groupPath))

			body, err := paths[groupPath].Schema("application/json")
			Expect(err).NotTo(HaveOccurred())

			var document struct {
				Components struct {
					Schemas map[string]map[string]any `json:"schemas"`
				} `json:"components"`
			}
			Expect(json.Unmarshal(body, &document)).To(Succeed())
			Expect(document.Components.Schemas).To(HaveKey(incidentReportSchema))

			reportSchema := document.Components.Schemas[incidentReportSchema]
			groupVersionKind := map[string]any{
				"group":   reportsGroupVersion().Group,
				"version": "v1alpha1",
				"kind":    "IncidentReport",
			}
			Expect(reportSchema["x-kubernetes-group-version-kind"]).To(ConsistOf(groupVersionKind))
		})

	It("lets a user that only the ClusterRole view binds list the reports but not create one, lets a user that the "+
		"writer ClusterRole of the chart binds create a report, and forbids a user with no binding",
		func(ctx SpecContext) {
			bind(ctx, viewerUser, "view")
			bind(ctx, writerUser, framework.Namespace+"-apiserver-writer")

			viewer := newReportsClient(impersonated(viewerUser))

			Eventually(ctx, func() error {
				_, err := viewer.list(ctx)

				return err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Succeed())

			code, _, err := viewer.create(ctx, newReport(string(uuid.NewUUID())))
			Expect(code).To(Equal(http.StatusForbidden))
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)

			writer := newReportsClient(impersonated(writerUser))
			report := newReport(string(uuid.NewUUID()))

			Eventually(ctx, func() (int, error) {
				code, _, err := writer.create(ctx, report)

				return code, err
			}).
				WithTimeout(framework.Timeout).
				WithPolling(framework.Interval).
				Should(Equal(http.StatusCreated))

			_, err = newReportsClient(impersonated(nobodyUser)).list(ctx)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		})
})
