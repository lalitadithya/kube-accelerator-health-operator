//go:build e2e

package incidents

import (
	"context"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// uuidName matches the name that the apiserver gives to a report: a UUID in lowercase.
const uuidName = `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`

// reportsOf returns the IncidentReports of the incident.
func reportsOf(ctx context.Context, incident *framework.IncidentBuilder) []v1alpha1.IncidentReport {
	GinkgoHelper()

	reports, err := f.Reports(ctx, incident)
	Expect(err).NotTo(HaveOccurred())

	return reports
}

// The history of the incident service runs in each replica of the apiserver, and writes the IncidentReports.
var _ = Describe("The history of the incident service", func() {
	It("creates an IncidentReport with a new UUID name for each incident, also for each resend", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		run := string(uuid.NewUUID())
		failure := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run))

		By("Step 1: a report creates the Incident, and a resend makes sure of an IncidentReport")
		f.Report(ctx, failure)

		_, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())

		f.Report(ctx, failure)

		reports := reportsOf(ctx, failure)
		Expect(reports).NotTo(BeEmpty())

		created := reports[0]
		Expect(created.Name).To(MatchRegexp(uuidName))
		Expect(created.Annotations).To(BeEmpty())
		Expect(created.Spec.Node).To(Equal(node))
		Expect(created.Spec.Agent).To(Equal(framework.ReporterAgent))
		Expect(created.Spec.Impacts).To(Equal([]v1alpha1.ReportImpact{{Scope: v1alpha1.ScopeNode,
			ComponentKind: "node", Name: node}}))
		Expect(created.Spec.Reason).To(Equal(framework.DefaultReason))
		Expect(created.Spec.Status).To(Equal(v1alpha1.ReportStatusCritical))
		Expect(created.Spec.RecoveryLadder).To(Equal([]v1alpha1.RecoveryStep{
			{Scope: v1alpha1.ScopeNode, Action: framework.DefaultAction}}))
		Expect(string(created.Spec.Measurements["run"].Raw)).To(MatchJSON(
			`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` + run + `"}`))

		By("Step 2: a resend adds an IncidentReport with a new name, and the earlier reports stay")
		f.Report(ctx, failure)

		resent := reportsOf(ctx, failure)
		Expect(resent).To(HaveLen(len(reports) + 1))

		names := map[string]bool{}
		for _, report := range resent {
			Expect(report.Name).To(MatchRegexp(uuidName))
			names[report.Name] = true
		}

		Expect(names).To(HaveLen(len(resent)))
		Expect(names).To(HaveKey(created.Name))

		By("Step 3: the end of the failure adds an IncidentReport")
		resolved := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run)).Resolved()
		f.Report(ctx, resolved)
		f.Report(ctx, resolved)

		Expect(reportsOf(ctx, resolved)).To(And(Not(BeEmpty()),
			HaveEach(HaveField("Spec.Status", v1alpha1.ReportStatusResolved))))
		Expect(reportsOf(ctx, failure)).To(HaveLen(len(resent)))
	})

	It("creates an IncidentReport and no Incident for an INFO incident, and for a dry run, also of an end",
		func(ctx SpecContext) {
			node := f.SelectNode(ctx, framework.KWOK)
			run := wrapperspb.String(string(uuid.NewUUID()))

			info := framework.NewIncident(node).WithMeasurement("run", run).Info()
			dryRun := framework.NewIncident(node).WithMeasurement("run", run).DryRun()
			dryRunEnd := framework.NewIncident(node).WithMeasurement("run", run).Resolved().DryRun()

			reports := map[*framework.IncidentBuilder]*v1alpha1.IncidentReport{}

			for _, incident := range []*framework.IncidentBuilder{info, dryRun, dryRunEnd} {
				f.Report(ctx, incident)

				created := reportsOf(ctx, incident)
				Expect(created).To(HaveLen(1))
				Expect(created[0].Name).To(MatchRegexp(uuidName))

				reports[incident] = &created[0]
			}

			Expect(reports[info].Spec).To(And(HaveField("Status", v1alpha1.ReportStatusInfo),
				HaveField("DryRun", false)))
			Expect(reports[dryRun].Spec).To(And(HaveField("Status", v1alpha1.ReportStatusCritical),
				HaveField("DryRun", true)))
			Expect(reports[dryRunEnd].Spec).To(And(HaveField("Status", v1alpha1.ReportStatusResolved),
				HaveField("DryRun", true)))

			_, err := f.GetIncident(ctx, node)
			Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the Incident of %s: %v", node, err)
		})
})
