//go:build e2e

package incidents

import (
	"context"
	"encoding/json"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// uuidV7Name matches the name that the apiserver gives to a report: a UUIDv7 in lowercase, which sorts by time.
const uuidV7Name = `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`

// tableMediaType is the media type of the table of kubectl get.
const tableMediaType = "application/json;as=Table;g=meta.k8s.io;v=v1"

// reportsOf returns the IncidentReports of the incident.
func reportsOf(ctx context.Context, incident *framework.IncidentBuilder) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	reports, err := f.Reports(ctx, incident)
	Expect(err).NotTo(HaveOccurred())

	return reports
}

// reportsPath returns the path of the IncidentReports of the mode.
func reportsPath() string {
	groupVersion := incidentv1alpha1.GroupVersion
	if f.IncidentsFromAPIServer {
		groupVersion = incidentv1alpha1.APIGroupVersion
	}

	return "/apis/" + groupVersion.String() + "/incidentreports"
}

// table returns the table of kubectl get for the path, through the kube-apiserver.
func table(ctx context.Context, path string) *metav1.Table {
	GinkgoHelper()

	body, err := f.Clientset.Discovery().
		RESTClient().
		Get().
		AbsPath(path).
		SetHeader("Accept", tableMediaType).
		DoRaw(ctx)
	Expect(err).NotTo(HaveOccurred())

	result := &metav1.Table{}
	Expect(json.Unmarshal(body, result)).To(Succeed(), string(body))

	return result
}

// The history of the incident service runs in each replica of the apiserver, and writes the IncidentReports.
var _ = Describe("The history of the incident service", func() {
	It("creates an IncidentReport with a new UUID name for each incident and each resend, also with no Incident for "+
		"an INFO incident and a dry run, and kubectl prints each report",
		func(ctx SpecContext) {
			nodeName := f.SelectNode(ctx, framework.KWOK)
			run := string(uuid.NewUUID())

			By("Step 1: an INFO incident and a dry run, also of an end, create a report each and no Incident")

			info := framework.NewIncident(nodeName).
				WithMeasurement("run", wrapperspb.String(run)).
				Info()
			dryRun := framework.NewIncident(nodeName).
				WithMeasurement("run", wrapperspb.String(run)).
				DryRun()
			dryRunEnd := framework.NewIncident(nodeName).
				WithMeasurement("run", wrapperspb.String(run)).
				Resolved().
				DryRun()

			onlyReports := map[*framework.IncidentBuilder]*incidentv1alpha1.IncidentReport{}

			for _, incident := range []*framework.IncidentBuilder{info, dryRun, dryRunEnd} {
				f.Report(ctx, incident)

				created := reportsOf(ctx, incident)
				Expect(created).To(HaveLen(1))
				Expect(created[0].Name).To(MatchRegexp(uuidV7Name))

				onlyReports[incident] = &created[0]
			}

			Expect(onlyReports[info].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusInfo), HaveField("DryRun", false)))
			Expect(onlyReports[dryRun].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusCritical), HaveField("DryRun", true)))
			Expect(onlyReports[dryRunEnd].Spec).
				To(And(HaveField("Status", incidentv1alpha1.ReportStatusResolved), HaveField("DryRun", true)))

			_, err := f.GetIncident(ctx, nodeName)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", nodeName, err)

			By("Step 2: a report creates the Incident, and a resend makes sure of an IncidentReport")

			failure := framework.NewIncident(nodeName).WithMeasurement("run", wrapperspb.String(run))
			f.Report(ctx, failure)

			_, err = f.GetIncident(ctx, nodeName)
			Expect(err).NotTo(HaveOccurred())

			f.Report(ctx, failure)

			reports := reportsOf(ctx, failure)
			Expect(reports).NotTo(BeEmpty())

			created := reports[0]
			Expect(created.Name).To(MatchRegexp(uuidV7Name))
			Expect(created.Annotations).To(BeEmpty())
			Expect(created.Spec.Node).To(Equal(nodeName))
			Expect(created.Spec.Agent).To(Equal(framework.Agent))
			Expect(created.Spec.Impacts).To(Equal([]incidentv1alpha1.ReportImpact{{
				Scope:         incidentv1alpha1.ScopeNode,
				ComponentKind: "node",
				Name:          nodeName,
			}}))
			Expect(created.Spec.Reason).To(Equal(framework.DefaultReason))
			Expect(created.Spec.Status).To(Equal(incidentv1alpha1.ReportStatusCritical))
			Expect(created.Spec.RecoveryLadder).To(Equal([]incidentv1alpha1.RecoveryStep{{
				Scope:  incidentv1alpha1.ScopeNode,
				Action: framework.DefaultAction,
			}}))

			runMeasurement := `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` + run + `"}`
			Expect(string(created.Spec.Measurements["run"].Raw)).To(MatchJSON(runMeasurement))

			By("Step 3: kubectl get prints the report with the columns of the mode")

			printed := table(ctx, reportsPath()+"/"+created.Name)

			var columns []string
			for _, column := range printed.ColumnDefinitions {
				columns = append(columns, column.Name)
			}

			want := []string{"Name", "Node", "Agent", "Reason", "Status", "Age"}
			if f.IncidentsFromAPIServer {
				want = append(want, "Component", "Action")
			}

			Expect(columns).To(Equal(want))
			Expect(printed.Rows).To(HaveLen(1))
			Expect(printed.Rows[0].Cells[:5]).To(Equal([]any{
				created.Name,
				nodeName,
				framework.Agent,
				framework.DefaultReason,
				"CRITICAL",
			}))

			if f.IncidentsFromAPIServer {
				Expect(printed.Rows[0].Cells[6:]).To(Equal([]any{"node/" + nodeName, framework.DefaultAction}))
			}

			By("Step 4: a resend adds an IncidentReport with a new name, and the earlier reports stay")
			f.Report(ctx, failure)

			resent := reportsOf(ctx, failure)
			Expect(resent).To(HaveLen(len(reports) + 1))

			names := map[string]bool{}

			for _, report := range resent {
				Expect(report.Name).To(MatchRegexp(uuidV7Name))
				names[report.Name] = true
			}

			Expect(names).To(HaveLen(len(resent)))
			Expect(names).To(HaveKey(created.Name))

			By("Step 5: the end of the failure adds an IncidentReport")

			resolved := framework.NewIncident(nodeName).
				WithMeasurement("run", wrapperspb.String(run)).
				Resolved()
			f.Report(ctx, resolved)
			f.Report(ctx, resolved)

			Expect(reportsOf(ctx, resolved)).
				To(And(Not(BeEmpty()), HaveEach(HaveField("Spec.Status", incidentv1alpha1.ReportStatusResolved))))
			Expect(reportsOf(ctx, failure)).To(HaveLen(len(resent)))
		})
})
