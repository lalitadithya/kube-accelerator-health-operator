//go:build e2e

package incidents

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// reportName returns the name that the incident service gives to the IncidentReport of the incident.
func reportName(incident *framework.IncidentBuilder) string {
	GinkgoHelper()

	name, err := framework.ReportName(incident)
	Expect(err).NotTo(HaveOccurred())

	return name
}

// The history runs in each replica of the apiserver, with the history on: the environment of the end-to-end tests
// turns it on. The report path creates the reports in the group of the mode, next to the writes of the Incidents. The
// client of the framework reads them there. The policy of the suite keeps the incidents. The specs do not stop the
// apiserver: in the MongoDB mode, the namespaces of the other specs cannot go while its APIService is not Available.
//
// After the write of an Incident, the reply can stop the report path. A resend changes no Incident, so its reply
// waits for its reports: after the resend, the report exists.
var _ = Describe("The history of the incident service", func() {
	It("creates an IncidentReport for each incident, creates none for a resend, and adds one for the end of the "+
		"failure", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		reports := f.Client

		// The apiserver keeps its reports at least while its pod runs, and in MongoDB longer. The measurement with the
		// run gives the reports of this run their own names.
		run := string(uuid.NewUUID())
		failure := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run))
		name := reportName(failure)

		By("Step 1: a report creates the Incident and the IncidentReport with the name of the hash; a resend makes " +
			"sure of the report")
		f.Report(ctx, failure)

		_, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())

		f.Report(ctx, failure)

		created := &v1alpha1.IncidentReport{}
		Expect(reports.Get(ctx, client.ObjectKey{Name: name}, created)).To(Succeed())

		Expect(created.Name).To(HaveLen(12))
		Expect(created.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, HavePrefix(name)))
		Expect(created.Spec.Impact).To(Equal(v1alpha1.ReportImpact{Scope: v1alpha1.ScopeNode,
			ComponentKind: "node", Name: node, Node: node}))
		Expect(created.Spec.Agent).To(Equal(framework.DefaultAgent))
		Expect(created.Spec.Reason).To(Equal(framework.DefaultReason))
		Expect(created.Spec.Status).To(Equal(v1alpha1.ReportStatusCritical))
		Expect(created.Spec.RecoveryLadder).To(Equal([]v1alpha1.RecoveryStep{
			{Scope: v1alpha1.ScopeNode, Action: framework.DefaultAction}}))
		Expect(string(created.Spec.Measurements["run"].Raw)).To(MatchJSON(
			`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` + run + `"}`))

		By("Step 2: the same report again has the same report name, so it adds no report")
		f.Report(ctx, failure)

		By("Step 3: the end of the failure adds a second IncidentReport")
		resolved := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run)).Resolved()
		resolvedName := reportName(resolved)
		Expect(resolvedName).NotTo(Equal(name))

		f.Report(ctx, resolved)
		f.Report(ctx, resolved)
		Expect(reports.Get(ctx, client.ObjectKey{Name: resolvedName}, &v1alpha1.IncidentReport{})).To(Succeed())

		// The resends created nothing: the report of step 1 stays, and the run has two reports.
		list := &v1alpha1.IncidentReportList{}
		Expect(reports.List(ctx, list)).To(Succeed())

		var ofRun []v1alpha1.IncidentReport

		for _, item := range list.Items {
			if strings.Contains(string(item.Spec.Measurements["run"].Raw), run) {
				ofRun = append(ofRun, item)
			}
		}

		Expect(ofRun).To(ConsistOf(
			And(HaveField("Name", name), HaveField("UID", created.UID)),
			And(HaveField("Name", resolvedName), HaveField("Spec.Status", v1alpha1.ReportStatusResolved))))
	})

	// The apiserver does not process an information or a dry run. Such a report writes no Incident, so its reply waits
	// for its IncidentReport: the report exists after the reply.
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

				report := &v1alpha1.IncidentReport{}
				Expect(f.Client.Get(ctx, client.ObjectKey{Name: reportName(incident)}, report)).To(Succeed())

				reports[incident] = report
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
