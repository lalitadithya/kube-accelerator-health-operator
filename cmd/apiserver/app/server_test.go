package app_test

import (
	"encoding/json"
	"maps"
	"net/http"
	"strconv"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apidiscoveryv2 "k8s.io/api/apidiscovery/v2"
	authenticationv1 "k8s.io/api/authentication/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
)

// The media types that the clients of the specs ask for.
const (
	// tableMediaType is the media type of the table of kubectl get.
	tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"
	// aggregatedDiscoveryMediaType is the media type of the aggregated discovery that the kube-apiserver reads.
	aggregatedDiscoveryMediaType = "application/json;g=apidiscovery.k8s.io;v=v2;as=APIGroupDiscoveryList"
	// incidentReportSchema is the name of the OpenAPI schema of an IncidentReport.
	incidentReportSchema = "io.x-k8s.node.accelerator-health.v1alpha1.IncidentReport"
)

// listReports lists the reports as the user of config with params, in pages of the largest limit when params has none.
func listReports(config *rest.Config, params map[string]string) (*incidentv1alpha1.IncidentReportList, error) {
	if _, paged := params["limit"]; paged {
		return listPage(config, params)
	}

	pageParams := maps.Clone(params)
	if pageParams == nil {
		pageParams = map[string]string{}
	}

	pageParams["limit"] = strconv.Itoa(incidentreport.MaxListLimit)

	all := &incidentv1alpha1.IncidentReportList{}

	for {
		page, err := listPage(config, pageParams)
		if err != nil {
			return page, err
		}

		if all.ResourceVersion == "" {
			all.ListMeta = page.ListMeta
		}

		all.Items = append(all.Items, page.Items...)

		if page.Continue == "" {
			all.Continue = ""

			return all, nil
		}

		delete(pageParams, "resourceVersion")
		delete(pageParams, "resourceVersionMatch")
		pageParams["continue"] = page.Continue
	}
}

// listPage lists one page of the reports as the user of config, with the query parameters.
func listPage(config *rest.Config, params map[string]string) (*incidentv1alpha1.IncidentReportList, error) {
	request := groupClient(config).
		Get().
		Resource("incidentreports")
	for key, value := range params {
		request = request.Param(key, value)
	}

	list := &incidentv1alpha1.IncidentReportList{}

	return list, request.Do(GinkgoT().Context()).Into(list)
}

// reportNames returns the names of the reports of list, in order.
func reportNames(list *incidentv1alpha1.IncidentReportList) []string {
	var names []string
	for _, report := range list.Items {
		names = append(names, report.Name)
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
		It("serves the aggregated discovery that the kube-apiserver merges into its own", func(ctx SpecContext) {
			code, body := get(ctx, admin, "/apis", aggregatedDiscoveryMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			groups := &apidiscoveryv2.APIGroupDiscoveryList{}
			Expect(json.Unmarshal(body, groups)).To(Succeed())
			Expect(groups.Items).To(ConsistOf(And(
				HaveField("Name", incidentv1alpha1.APIGroupName),
				HaveField("Versions", ConsistOf(And(
					HaveField("Version", "v1alpha1"),
					HaveField("Resources", ContainElement(And(
						HaveField("Resource", "incidentreports"),
						HaveField("Scope", apidiscoveryv2.ScopeCluster),
						HaveField("SingularResource", "incidentreport"),
						HaveField("ResponseKind.Kind", "IncidentReport"),
						HaveField("Verbs", ConsistOf("create", "get", "list", "watch")),
						HaveField("ShortNames", ConsistOf("ir")),
					))),
				))),
			)))
		})
	})

	Describe("list", func() {
		DescribeTable("lists the reports that a selector selects",
			func(params map[string]string, want []string) {
				list, err := listReports(admin, params)
				Expect(err).NotTo(HaveOccurred())
				Expect(reportNames(list)).To(Equal(want))
			},
			Entry("a label selector", map[string]string{"labelSelector": "example.com/pool=inference"}, []string{"report-gpu"}),
			// metrics-server: pkg/api/node_test.go: TestNodeList/With FieldOptions
			Entry(
				"the field selector metadata.name",
				map[string]string{"fieldSelector": "metadata.name=report-node"},
				[]string{"report-node"},
			),
			Entry("selectors that select no report", map[string]string{"labelSelector": "example.com/pool=none"}, nil),
		)

		// metrics-server: pkg/api/table_test.go: TestNodeList_ConvertToTable
		It("returns the table that kubectl asks for, with the metadata of each report, and the pages that kubectl "+
			"get --chunk-size reads, with no count of the rest of the list",
			func(ctx SpecContext) {
				code, body := get(ctx, admin, groupVersionPath+"/incidentreports?limit=500", tableMediaType)
				Expect(code).To(Equal(http.StatusOK), string(body))

				result := table(body)
				Expect(result.Kind).To(Equal("Table"))
				Expect(result.ResourceVersion).To(Equal("3"))
				Expect(result.ColumnDefinitions).To(HaveEach(HaveField("Type", "string")))

				var (
					names      []string
					priorities []int32
				)

				for _, column := range result.ColumnDefinitions {
					names = append(names, column.Name)
					priorities = append(priorities, column.Priority)
				}

				Expect(names).To(Equal([]string{"Name", "Node", "Agent", "Reason", "Status", "Age", "Component", "Action"}))
				Expect(priorities).To(Equal([]int32{0, 0, 0, 0, 0, 0, 1, 1}))
				Expect(result.Rows).To(HaveLen(2))
				Expect(result.Rows[1].Cells).To(Equal([]any{
					"report-node",
					"node-1",
					"monitors/health-check",
					"DeviceFellOffBus",
					"CRITICAL",
					"5m",
					"node/node-1",
					"REBOOT",
				}))

				metadata := &metav1.PartialObjectMetadata{}
				Expect(json.Unmarshal(result.Rows[1].Object.Raw, metadata)).To(Succeed())
				Expect(metadata.Kind).To(Equal("PartialObjectMetadata"))
				Expect(metadata.Name).To(Equal("report-node"))
				Expect(metadata.Labels).To(Equal(nodeReport.Labels))

				code, body = get(ctx, admin, groupVersionPath+"/incidentreports?limit=1", tableMediaType)
				Expect(code).To(Equal(http.StatusOK), string(body))

				page := table(body)
				Expect(page.Rows).To(HaveLen(1))
				Expect(page.Continue).NotTo(BeEmpty())
				Expect(page.RemainingItemCount).To(BeNil(), "a page of the reports counts no rest of the list")
			},
		)
	})

	Describe("get", func() {
		// metrics-server: pkg/api/node_test.go: TestNodeGet/Normal
		It("gets a report with every field of its spec", func(ctx SpecContext) {
			body, err := groupClient(admin).
				Get().
				Resource("incidentreports").
				Name("report-node").
				DoRaw(ctx)
			Expect(err).NotTo(HaveOccurred())

			report := &incidentv1alpha1.IncidentReport{}
			Expect(json.Unmarshal(body, report)).To(Succeed())

			want := nodeReport

			Expect(report.Kind).To(Equal("IncidentReport"))
			Expect(report.APIVersion).To(Equal(incidentv1alpha1.APIGroupVersion.String()))
			Expect(report.UID).To(Equal(want.UID))
			Expect(report.ResourceVersion).To(Equal("2"))
			Expect(report.Spec).To(BeComparableTo(want.Spec))
			Expect(report.Spec.Measurements["xid"].Raw).To(MatchJSON(
				`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`,
			))
		})

		// metrics-server: pkg/api/node_test.go: TestNodeGet/Node doesn't exist
		It("returns NotFound of the resource incidentreports for a name that the store does not have",
			func(ctx SpecContext) {
				err := groupClient(admin).
					Get().
					Resource("incidentreports").
					Name("report-missing").
					Do(ctx).
					Error()
				Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
				Expect(err).To(MatchError(
					`incidentreports.api.accelerator-health.node.x-k8s.io "report-missing" not found`,
				))
			},
		)

		It("returns one row for kubectl get with a name", func(ctx SpecContext) {
			code, body := get(ctx, admin, groupVersionPath+"/incidentreports/report-gpu", tableMediaType)
			Expect(code).To(Equal(http.StatusOK), string(body))

			result := table(body)
			Expect(result.Rows).To(HaveLen(1))
			Expect(result.Rows[0].Cells).To(Equal([]any{
				"report-gpu",
				"node-2",
				"monitors/gpu-health-monitor",
				"GpuDoubleBitEccError",
				"WARNING",
				"3h",
				"gpu/gpu-1a2b",
				"COMPONENT_RESET",
			}))
		})
	})

	Describe("the paths that it does not serve", func() {
		It("serves no /debug/pprof and no /debug/flags path", func(ctx SpecContext) {
			for _, path := range []string{"/debug/pprof/", "/debug/flags/"} {
				code, body := get(ctx, admin, path, "")
				Expect(code).To(Equal(http.StatusNotFound), "%s: %s", path, string(body))
			}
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
					"group":   incidentv1alpha1.APIGroupName,
					"version": "v1alpha1",
					"kind":    "IncidentReport",
				}))
				Expect(schema["properties"]).To(HaveKey("spec"))
			},
		)
	})

	Describe("authentication and authorization", func() {
		It("forbids an anonymous request to the API, and answers the probes /livez and /readyz", func(ctx SpecContext) {
			code, body := get(ctx, anonymous, groupVersionPath+"/incidentreports", "")
			Expect(code).To(Equal(http.StatusForbidden), string(body))

			for _, probe := range []string{"/livez", "/readyz"} {
				code, body := get(ctx, anonymous, probe, "")
				Expect(code).To(Equal(http.StatusOK), "%s: %s", probe, string(body))
			}
		})

		It("authenticates the token of a service account with a TokenReview", func(ctx SpecContext) {
			account := &corev1.ServiceAccount{
				ObjectMeta: metav1.ObjectMeta{
					GenerateName: "apiserver-reader-",
					Namespace:    metav1.NamespaceDefault,
				},
			}
			Expect(env.Client.Create(ctx, account)).To(Succeed())
			DeferCleanup(func(ctx SpecContext) { Expect(env.Client.Delete(ctx, account)).To(Succeed()) })

			subject := rbacv1.Subject{
				Kind:      rbacv1.ServiceAccountKind,
				Name:      account.Name,
				Namespace: account.Namespace,
			}
			readerBinding(ctx, subject)

			token, err := env.Clientset.CoreV1().
				ServiceAccounts(account.Namespace).
				CreateToken(ctx, account.Name, &authenticationv1.TokenRequest{}, metav1.CreateOptions{})
			Expect(err).NotTo(HaveOccurred())

			withToken := rest.AnonymousClientConfig(anonymous)
			withToken.BearerToken = token.Status.Token
			listWithToken := func() error {
				_, err := listReports(withToken, nil)

				return err
			}

			Eventually(ctx, listWithToken).
				WithTimeout(eventuallyTimeout).
				WithPolling(pollingInterval).
				Should(Succeed())

			withToken.BearerToken = "not-a-token"
			_, err = listReports(withToken, nil)
			Expect(apierrors.IsUnauthorized(err)).To(BeTrue(), "%v", err)
		})
	})
})
