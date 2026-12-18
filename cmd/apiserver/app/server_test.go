package app_test

import (
	"encoding/json"
	"net/http"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apidiscoveryv2 "k8s.io/api/apidiscovery/v2"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
)

// The media types that the clients of the specs ask for.
const (
	// tableMediaType is the media type of the table of kubectl get.
	tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"
	// aggregatedDiscoveryMediaType is the media type of the aggregated discovery, which the kube-apiserver reads from
	// an aggregated API server.
	aggregatedDiscoveryMediaType = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
	// incidentReportSchema is the name of the OpenAPI schema of an IncidentReport.
	incidentReportSchema = "io.x-k8s.node.accelerator-health.apiserver.v1alpha1.IncidentReport"
)

// listReports lists the reports as the user of config, with the query parameters.
func listReports(config *rest.Config, params map[string]string) (*v1alpha1.IncidentReportList, error) {
	request := groupClient(config).Get().Resource("incidentreports")
	for key, value := range params {
		request = request.Param(key, value)
	}

	list := &v1alpha1.IncidentReportList{}

	return list, request.Do(GinkgoT().Context()).Into(list)
}

// reportNames returns the names of the reports of list, in order.
func reportNames(list *v1alpha1.IncidentReportList) []string {
	var names []string
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}

	return names
}

// table decodes a table of kubectl.
func table(body []byte) *metav1.Table {
	GinkgoHelper()

	result := &metav1.Table{}
	Expect(json.Unmarshal(body, result)).To(Succeed(), string(body))

	return result
}

var _ = Describe("The apiserver, as an aggregated API server", func() {
	Describe("discovery", func() {
		It("lists its group, with v1alpha1 as the preferred version", func() {
			groups, err := discovery.NewDiscoveryClientForConfigOrDie(admin).ServerGroups()
			Expect(err).NotTo(HaveOccurred())
			Expect(groups.Groups).To(ConsistOf(And(
				HaveField("Name", apiserver.GroupName),
				HaveField("PreferredVersion.GroupVersion", v1alpha1.SchemeGroupVersion.String()))))
		})

		It("lists incidentreports: cluster-scoped, the kind IncidentReport, the verbs create, get and list, the short "+
			"name ir",
			func() {
				resources, err := discovery.NewDiscoveryClientForConfigOrDie(admin).
					ServerResourcesForGroupVersion(v1alpha1.SchemeGroupVersion.String())
				Expect(err).NotTo(HaveOccurred())
				Expect(resources.APIResources).To(ConsistOf(And(
					HaveField("Name", "incidentreports"),
					HaveField("SingularName", "incidentreport"),
					HaveField("Namespaced", false),
					HaveField("Kind", "IncidentReport"),
					HaveField("Verbs", ConsistOf("create", "get", "list")),
					HaveField("ShortNames", ConsistOf("ir")))))
			})

		It("serves the aggregated discovery that the kube-apiserver merges into its own", func(ctx SpecContext) {
			code, body := get(ctx, admin, "/apis", aggregatedDiscoveryMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			groups := &apidiscoveryv2.APIGroupDiscoveryList{}
			Expect(json.Unmarshal(body, groups)).To(Succeed())
			Expect(groups.Items).To(ConsistOf(And(
				HaveField("Name", apiserver.GroupName),
				HaveField("Versions", ConsistOf(And(
					HaveField("Version", "v1alpha1"),
					HaveField("Resources", ConsistOf(And(
						HaveField("Resource", "incidentreports"),
						HaveField("Scope", apidiscoveryv2.ScopeCluster),
						HaveField("SingularResource", "incidentreport"),
						HaveField("ResponseKind.Kind", "IncidentReport"),
						HaveField("Verbs", ConsistOf("create", "get", "list")),
						HaveField("ShortNames", ConsistOf("ir")))))))))))
		})
	})

	Describe("list", func() {
		It("lists the reports of the store, sorted by name, with the revision of the store as the resourceVersion",
			func() {
				list, err := listReports(admin, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(reportNames(list)).To(Equal([]string{"report-gpu", "report-node"}))
				Expect(list.ResourceVersion).To(Equal("3"))
				Expect(list.Items[1].Spec).To(BeComparableTo(nodeReport.Spec))
			})

		DescribeTable("lists the reports that a selector selects",
			func(params map[string]string, want []string) {
				list, err := listReports(admin, params)
				Expect(err).NotTo(HaveOccurred())
				Expect(reportNames(list)).To(Equal(want))
			},
			Entry("a label selector", map[string]string{"labelSelector": "example.com/pool=inference"},
				[]string{"report-gpu"}),
			Entry("the field selector metadata.name", map[string]string{"fieldSelector": "metadata.name=report-node"},
				[]string{"report-node"}),
			Entry("selectors that select no report", map[string]string{"labelSelector": "example.com/pool=none"},
				nil),
		)

		It("rejects a field selector of a field that is not metadata.name", func() {
			_, err := listReports(admin, map[string]string{"fieldSelector": "spec.agent=health-check"})
			Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring(`"spec.agent" is not a known field selector`)))
		})

		It("returns the table that kubectl asks for, with the metadata of each report", func(ctx SpecContext) {
			code, body := get(ctx, admin, groupVersionPath+"/incidentreports", tableMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			result := table(body)
			Expect(result.Kind).To(Equal("Table"))
			Expect(result.ResourceVersion).To(Equal("3"))
			Expect(result.ColumnDefinitions).To(HaveEach(HaveField("Type", "string")))
			Expect(result.ColumnDefinitions).To(HaveLen(8))
			Expect(result.Rows).To(HaveLen(2))
			Expect(result.Rows[1].Cells).To(Equal([]any{"report-node", "node-1", "health-check", "DeviceFellOffBus",
				"CRITICAL", "5m", "node/node-1", "REBOOT"}))

			metadata := &metav1.PartialObjectMetadata{}
			Expect(json.Unmarshal(result.Rows[1].Object.Raw, metadata)).To(Succeed())
			Expect(metadata.Kind).To(Equal("PartialObjectMetadata"))
			Expect(metadata.Name).To(Equal("report-node"))
			Expect(metadata.Labels).To(Equal(nodeReport.Labels))
		})

		It("returns a table with no rows when no report matches, so kubectl prints No resources found",
			func(ctx SpecContext) {
				code, body := get(ctx, admin, groupVersionPath+"/incidentreports?labelSelector=example.com%2Fpool%3Dnone",
					tableMediaType)
				Expect(code).To(Equal(http.StatusOK), string(body))
				Expect(table(body).Rows).To(BeEmpty())
			})

		It("lists the reports at an exact resourceVersion of its history, as they were then", func() {
			list, err := listReports(admin, map[string]string{"resourceVersion": "2", "resourceVersionMatch": "Exact"})
			Expect(err).NotTo(HaveOccurred())
			Expect(reportNames(list)).To(Equal([]string{"report-node"}))
			Expect(list.ResourceVersion).To(Equal("2"))
		})

		It("lists the reports in pages: a page after a new report reads the revision of the first page",
			func(ctx SpecContext) {
				for _, node := range []string{"node-paged-1", "node-paged-2"} {
					_, _, err := createReport(ctx, writer, newReport(node), nil)
					Expect(err).NotTo(HaveOccurred())
				}

				first, err := listReports(reader, map[string]string{"limit": "1"})
				Expect(err).NotTo(HaveOccurred())
				Expect(first.Items).To(HaveLen(1))
				Expect(first.Continue).NotTo(BeEmpty())

				// The router writes a report between two pages of kubectl.
				_, created, err := createReport(ctx, writer, newReport("node-paged-3"), nil)
				Expect(err).NotTo(HaveOccurred())

				var names []string
				for page := first; ; {
					names = append(names, reportNames(page)...)
					if page.Continue == "" {
						break
					}

					page, err = listReports(reader, map[string]string{"limit": "1", "continue": page.Continue})
					Expect(err).NotTo(HaveOccurred())
					Expect(page.ResourceVersion).To(Equal(first.ResourceVersion))
				}

				Expect(names).NotTo(ContainElement(created.Name))

				all, err := listReports(reader, nil)
				Expect(err).NotTo(HaveOccurred())
				Expect(reportNames(all)).To(ContainElement(created.Name))
				Expect(names).To(HaveLen(len(all.Items) - 1))
			})
	})

	Describe("get", func() {
		It("gets a report with every field of its spec", func(ctx SpecContext) {
			body, err := groupClient(admin).Get().Resource("incidentreports").Name("report-node").DoRaw(ctx)
			Expect(err).NotTo(HaveOccurred())

			report := &v1alpha1.IncidentReport{}
			Expect(json.Unmarshal(body, report)).To(Succeed())

			want := nodeReport
			Expect(report.Kind).To(Equal("IncidentReport"))
			Expect(report.APIVersion).To(Equal(v1alpha1.SchemeGroupVersion.String()))
			Expect(report.UID).To(Equal(want.UID))
			Expect(report.ResourceVersion).To(Equal("2"))
			Expect(report.Spec).To(BeComparableTo(want.Spec))
			Expect(report.Spec.Measurements["xid"].Raw).To(MatchJSON(
				`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`))
		})

		It("returns NotFound of the resource incidentreports for a name that the store does not have",
			func(ctx SpecContext) {
				err := groupClient(admin).Get().Resource("incidentreports").Name("report-missing").Do(ctx).Error()
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
				Expect(err).To(MatchError(
					`incidentreports.apiserver.accelerator-health.node.x-k8s.io "report-missing" not found`))
			})

		It("returns one row for kubectl get with a name", func(ctx SpecContext) {
			code, body := get(ctx, admin, groupVersionPath+"/incidentreports/report-gpu", tableMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			result := table(body)
			Expect(result.Rows).To(HaveLen(1))
			Expect(result.Rows[0].Cells).To(Equal([]any{"report-gpu", "node-2", "gpu-health-monitor",
				"GpuDoubleBitEccError", "WARNING", "3h", "GPU/gpu-1a2b", "COMPONENT_RESET"}))
		})
	})

	Describe("the verbs that it does not serve", func() {
		// The apiserver serves no profiles of the Go runtime and no debug flags, also to a user in system:masters.
		It("serves no /debug/pprof and no /debug/flags path", func(ctx SpecContext) {
			for _, path := range []string{"/debug/pprof/", "/debug/flags/"} {
				code, body := get(ctx, admin, path, "")
				Expect(code).To(Equal(http.StatusNotFound), "%s: %s", path, string(body))
			}
		})

		It("refuses a watch: the resource serves no watch", func(ctx SpecContext) {
			code, body := get(ctx, admin, groupVersionPath+"/incidentreports?watch=true", "")
			Expect(code).To(Equal(http.StatusMethodNotAllowed), string(body))
		})

		It("refuses an update, a patch and a delete, because a report does not change", func(ctx SpecContext) {
			client := groupClient(admin)

			err := client.Put().Resource("incidentreports").Name("report-node").Body(nodeReport.DeepCopy()).Do(ctx).
				Error()
			Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "update: %v", err)

			err = client.Patch(types.MergePatchType).Resource("incidentreports").Name("report-node").
				Body([]byte(`{"spec":{"reason":"Changed"}}`)).Do(ctx).Error()
			Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "patch: %v", err)

			err = client.Delete().Resource("incidentreports").Name("report-node").Do(ctx).Error()
			Expect(apierrors.IsMethodNotSupported(err)).To(BeTrue(), "delete: %v", err)
		})
	})

	Describe("OpenAPI", func() {
		It("serves OpenAPI v3 of its group, with the schema of IncidentReport that kubectl explain reads",
			func(ctx SpecContext) {
				code, body := get(ctx, admin, "/openapi/v3", "application/json")
				Expect(code).To(Equal(http.StatusOK), string(body))

				var paths struct {
					Paths map[string]struct {
						ServerRelativeURL string `json:"serverRelativeURL"`
					} `json:"paths"`
				}
				Expect(json.Unmarshal(body, &paths)).To(Succeed())

				groupPath := strings.TrimPrefix(groupVersionPath, "/")
				Expect(paths.Paths).To(HaveKey(groupPath))

				code, body = get(ctx, admin, paths.Paths[groupPath].ServerRelativeURL, "application/json")
				Expect(code).To(Equal(http.StatusOK), string(body))

				var document struct {
					Components struct {
						Schemas map[string]map[string]any `json:"schemas"`
					} `json:"components"`
				}
				Expect(json.Unmarshal(body, &document)).To(Succeed())
				Expect(document.Components.Schemas).To(HaveKey(incidentReportSchema))

				schema := document.Components.Schemas[incidentReportSchema]
				Expect(schema["x-kubernetes-group-version-kind"]).To(ConsistOf(map[string]any{
					"group": apiserver.GroupName, "version": "v1alpha1", "kind": "IncidentReport"}))
				Expect(schema["properties"]).To(HaveKey("spec"))
			})

		It("serves OpenAPI v2 with the definition of IncidentReport", func(ctx SpecContext) {
			code, body := get(ctx, admin, "/openapi/v2", "application/json")
			Expect(code).To(Equal(http.StatusOK), string(body))

			var document struct {
				Definitions map[string]map[string]any `json:"definitions"`
			}
			Expect(json.Unmarshal(body, &document)).To(Succeed())
			Expect(document.Definitions).To(HaveKey(incidentReportSchema))
			Expect(document.Definitions[incidentReportSchema]["x-kubernetes-group-version-kind"]).To(ConsistOf(
				map[string]any{"group": apiserver.GroupName, "version": "v1alpha1", "kind": "IncidentReport"}))
		})
	})

	Describe("authentication and authorization", func() {
		It("lets a user with get and list on incidentreports read the reports", func(ctx SpecContext) {
			list, err := listReports(viewer, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(HaveLen(2))

			Expect(groupClient(viewer).Get().Resource("incidentreports").Name("report-gpu").Do(ctx).Error()).
				To(Succeed())
		})

		It("forbids a user with no binding", func() {
			_, err := listReports(nobody, nil)
			Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
		})

		It("forbids an anonymous request to the API, and answers the probes /livez and /readyz", func(ctx SpecContext) {
			code, body := get(ctx, anonymous, groupVersionPath+"/incidentreports", "")
			Expect(code).To(Equal(http.StatusForbidden), string(body))

			for _, probe := range []string{"/livez", "/readyz"} {
				code, body := get(ctx, anonymous, probe, "")
				Expect(code).To(Equal(http.StatusOK), "%s: %s", probe, string(body))
			}
		})

		It("authenticates the token of a service account with a TokenReview", func(ctx SpecContext) {
			account := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{GenerateName: "apiserver-reader-",
				Namespace: metav1.NamespaceDefault}}
			Expect(env.Client.Create(ctx, account)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(env.Client.Delete(ctx, account)).To(Succeed()) })

			readerBinding(ctx, rbacv1.Subject{Kind: rbacv1.ServiceAccountKind, Name: account.Name,
				Namespace: account.Namespace})

			token, err := env.Clientset.CoreV1().ServiceAccounts(account.Namespace).CreateToken(ctx, account.Name,
				&authenticationv1.TokenRequest{}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			withToken := rest.AnonymousClientConfig(anonymous)
			withToken.BearerToken = token.Status.Token
			Eventually(ctx, func() error {
				_, err := listReports(withToken, nil)

				return err
			}).Should(Succeed())

			withToken.BearerToken = "not-a-token"
			_, err = listReports(withToken, nil)
			Expect(apierrors.IsUnauthorized(err)).To(BeTrue(), "%v", err)
		})
	})
})
