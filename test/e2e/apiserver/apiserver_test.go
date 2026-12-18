//go:build e2e

package apiserver

import (
	"encoding/json"
	"errors"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/restmapper"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiserverv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/apis/apiserver/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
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

// incidentReportSchema is the name of the OpenAPI schema of an IncidentReport.
const incidentReportSchema = "io.x-k8s.node.accelerator-health.apiserver.v1alpha1.IncidentReport"

var _ = Describe("The apiserver, through the kube-apiserver", func() {
	It("has an APIService that the kube-apiserver reports as Available", func(ctx SpecContext) {
		condition, err := apiServiceCondition(ctx, "Available")
		Expect(err).NotTo(HaveOccurred())
		Expect(condition).To(HaveKeyWithValue("status", "True"))
		Expect(condition).To(HaveKeyWithValue("reason", "Passed"))
	})

	// kubectl api-resources reads the preferred resources.
	It("is in the discovery of the kube-apiserver: incidentreports, and the incidents when it serves them, in its own "+
		"API group", func() {
		resources, err := f.Clientset.Discovery().ServerPreferredResources()
		if err != nil {
			// Another aggregated API of the cluster can fail. The discovery of the apiserver must not.
			var failed *discovery.ErrGroupDiscoveryFailed
			Expect(errors.As(err, &failed)).To(BeTrue(), "%v", err)
			Expect(failed.Groups).NotTo(HaveKey(apiserverv1alpha1.SchemeGroupVersion))
		}

		served := []any{And(
			HaveField("Name", "incidentreports"),
			HaveField("SingularName", "incidentreport"),
			HaveField("Namespaced", false),
			HaveField("Kind", "IncidentReport"),
			HaveField("Verbs", ConsistOf("create", "get", "list")),
			HaveField("ShortNames", ConsistOf("ir")))}

		// The Incidents of the apiserver have the verbs of a CRD, and no short name, as the CRD.
		if f.IncidentsFromAPIServer {
			served = append(served, And(
				HaveField("Name", "incidents"),
				HaveField("SingularName", "incident"),
				HaveField("Namespaced", false),
				HaveField("Kind", "Incident"),
				HaveField("Verbs", ConsistOf("create", "delete", "deletecollection", "get", "list", "patch", "update",
					"watch")),
				HaveField("ShortNames", BeEmpty())))
		}

		Expect(resources).To(ContainElement(And(
			HaveField("GroupVersion", apiserverv1alpha1.SchemeGroupVersion.String()),
			HaveField("APIResources", ConsistOf(served...)))))
	})

	// kubectl finds the group of a resource name with the RESTMapper of client-go: the first group of discovery that
	// has the name. The APIService has a priority above the CRD groups when the apiserver serves the Incidents.
	It("resolves incidents to the group of the mode, as kubectl does: the apiserver when it serves them, else the CRD",
		func() {
			groupResources, err := restmapper.GetAPIGroupResources(f.Clientset.Discovery())
			if err != nil {
				Expect(groupResources).NotTo(BeEmpty(), "%v", err)
			}

			resource, err := restmapper.NewDiscoveryRESTMapper(groupResources).ResourceFor(
				schema.GroupVersionResource{Resource: "incidents"})
			Expect(err).NotTo(HaveOccurred())

			group := v1alpha1.GroupVersion.Group
			if f.IncidentsFromAPIServer {
				group = apiserverv1alpha1.SchemeGroupVersion.Group
			}

			Expect(resource.Group).To(Equal(group))
		})

	// Other specs create reports, and the apiserver keeps them while its pod runs. A label that no report has selects
	// no report.
	It("lists the IncidentReports with a resourceVersion, and no report for a label that no report has",
		func(ctx SpecContext) {
			list, err := reports.list(ctx)
			Expect(err).NotTo(HaveOccurred())
			Expect(list.ResourceVersion).NotTo(BeEmpty())

			list, err = reports.list(ctx, client.MatchingLabels{runLabel: "none"})
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(BeEmpty())
		})

	// kubectl get incidentreports asks for this table, and prints "No resources found" for a table with no rows.
	It("returns a table with the columns of the apiserver, and no rows when no report matches", func(ctx SpecContext) {
		result := table(ctx, groupVersionPath+"/incidentreports", runLabel+"=none")
		Expect(result.Rows).To(BeEmpty())

		var names []string
		for _, column := range result.ColumnDefinitions {
			names = append(names, column.Name)
		}

		Expect(names).To(Equal([]string{"Name", "Node", "Agent", "Reason", "Status", "Age", "Component", "Action"}))
	})

	It("returns NotFound for a name that the apiserver does not have", func(ctx SpecContext) {
		err := reports.Get(ctx, client.ObjectKey{Name: "e2e-missing-report"}, &apiserverv1alpha1.IncidentReport{})
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)

		_, err = getRaw(ctx, groupVersionPath+"/incidentreports/e2e-missing-report", tableMediaType, "")
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
	})

	// kubectl explain reads the OpenAPI v3 document of the group, which the kube-apiserver takes from the apiserver.
	It("serves the OpenAPI v3 of its group through the kube-apiserver, with the schema of IncidentReport",
		func() {
			paths, err := f.Clientset.Discovery().OpenAPIV3().Paths()
			Expect(err).NotTo(HaveOccurred())

			groupPath := "apis/" + apiserverv1alpha1.SchemeGroupVersion.String()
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
			Expect(document.Components.Schemas[incidentReportSchema]["x-kubernetes-group-version-kind"]).To(ConsistOf(
				map[string]any{"group": apiserverv1alpha1.GroupName, "version": "v1alpha1", "kind": "IncidentReport"}))
		})

	// The flow of a user: a writer creates a report, and kubectl gets it by its name and lists it. The apiserver writes
	// nothing for a heartbeat of the report.
	It("creates an IncidentReport with the hash as its name, gets it and lists it, and writes nothing for a heartbeat",
		func(ctx SpecContext) {
			run := string(uuid.NewUUID())
			ofRun := client.MatchingLabels{runLabel: run}
			report := newReport(run, 79)

			By("Step 1: the create returns 201, and the name is the first 7 characters of the hash of the spec")
			code, created, err := reports.create(ctx, report)
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusCreated))
			Expect(created.Name).To(HaveLen(7))
			Expect(created.Name).To(Equal(nameOf(report)))
			Expect(created.Annotations).To(HaveKeyWithValue(apiserverv1alpha1.HashAnnotation, HavePrefix(created.Name)))
			Expect(created.UID).NotTo(BeEmpty())
			Expect(created.ResourceVersion).NotTo(BeEmpty())

			By("Step 2: a get by the name returns the report")
			got := &apiserverv1alpha1.IncidentReport{}
			Expect(reports.Get(ctx, client.ObjectKey{Name: created.Name}, got)).To(Succeed())
			Expect(got.UID).To(Equal(created.UID))
			Expect(got.Spec).To(BeComparableTo(report.Spec))

			By("Step 3: the list has the report, and kubectl get prints its row")
			list, err := reports.list(ctx, ofRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(ConsistOf(HaveField("Name", created.Name)))

			rows := table(ctx, groupVersionPath+"/incidentreports", runLabel+"="+run).Rows
			Expect(rows).To(HaveLen(1))
			Expect(rows[0].Cells).To(HaveLen(8))
			Expect(rows[0].Cells[:5]).To(Equal([]any{created.Name, "e2e-apiserver-node", "e2e-apiserver", "GpuXidError",
				"CRITICAL"}))

			By("Step 4: a heartbeat with another startTime returns AlreadyExists, and the apiserver keeps one report")
			heartbeat := newReport(run, 79)
			heartbeat.Spec.StartTime = &metav1.Time{Time: report.Spec.StartTime.Add(time.Minute)}

			code, _, err = reports.create(ctx, heartbeat)
			Expect(code).To(Equal(http.StatusConflict))
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

			list, err = reports.list(ctx, ofRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(ConsistOf(HaveField("UID", created.UID)))

			By("Step 5: a report with another measurement gets a second name, and the apiserver keeps two reports")
			other := newReport(run, 94)

			code, second, err := reports.create(ctx, other)
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusCreated))
			Expect(second.Name).To(HaveLen(7))
			Expect(second.Name).To(Equal(nameOf(other)))
			Expect(second.Name).NotTo(Equal(created.Name))

			list, err = reports.list(ctx, ofRun)
			Expect(err).NotTo(HaveOccurred())
			Expect(list.Items).To(ConsistOf(HaveField("Name", created.Name), HaveField("Name", second.Name)))
		})

	// The chart has a ClusterRole for the writers, and binds it only to the service account of the router. The
	// kube-apiserver authorizes the request, and the apiserver authorizes it again.
	It("lets a user that the writer ClusterRole of the chart binds create a report", func(ctx SpecContext) {
		binding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: writerUser},
			RoleRef: rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole",
				Name: framework.Namespace + "-apiserver-writer"},
			Subjects: []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: writerUser}},
		}
		Expect(client.IgnoreAlreadyExists(f.Client.Create(ctx, binding))).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
		})

		writer := newReportsClient(impersonated(writerUser))
		report := newReport(string(uuid.NewUUID()), 79)

		Eventually(ctx, func() (int, error) {
			code, _, err := writer.create(ctx, report)

			return code, err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Equal(http.StatusCreated))
	})

	// The chart adds the rights to read the IncidentReports to the ClusterRole view. The kube-apiserver authorizes
	// the request, and the apiserver authorizes it again with a SubjectAccessReview.
	It("lets a user that only the ClusterRole view binds list the reports but not create one, and forbids a user "+
		"with no binding", func(ctx SpecContext) {
		binding := &rbacv1.ClusterRoleBinding{
			ObjectMeta: metav1.ObjectMeta{Name: viewerUser},
			RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "ClusterRole", Name: "view"},
			Subjects:   []rbacv1.Subject{{Kind: rbacv1.UserKind, APIGroup: rbacv1.GroupName, Name: viewerUser}},
		}
		Expect(client.IgnoreAlreadyExists(f.Client.Create(ctx, binding))).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(f.Client.Delete(ctx, binding))).To(Succeed())
		})

		viewer := newReportsClient(impersonated(viewerUser))
		Eventually(ctx, func() error {
			_, err := viewer.list(ctx)

			return err
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		code, _, err := viewer.create(ctx, newReport(string(uuid.NewUUID()), 79))
		Expect(code).To(Equal(http.StatusForbidden))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)

		_, err = newReportsClient(impersonated(nobodyUser)).list(ctx)
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})
})
