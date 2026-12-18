//go:build e2e

package incidents

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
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
// turns it on. The incident service creates the reports in the group of the mode, after the writes of the Incidents.
// The client of the framework reads them there. The specs need no policy, and they do not stop the apiserver: in the
// MongoDB mode, the namespaces of the other specs cannot go while its APIService is not Available.
var _ = Describe("The history of the incident service", func() {
	It("creates an IncidentReport after the Incident, creates none for a resend, and adds one for the end of the "+
		"failure", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		reports := f.Client

		// The apiserver keeps its reports at least while its pod runs, and in MongoDB longer. The measurement with the
		// run gives the reports of this run their own names.
		run := string(uuid.NewUUID())
		failure := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run))
		name := reportName(failure)

		By("Step 1: a report creates the Incident, and then the IncidentReport with the name of the hash")
		f.Report(ctx, failure)

		_, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())

		// The reply comes after the create of the report.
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

		By("Step 2: the same report again does not change the Incident, so it creates no report")
		f.Report(ctx, failure)

		By("Step 3: the end of the failure adds a second IncidentReport")
		resolved := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run)).Resolved()
		resolvedName := reportName(resolved)
		Expect(resolvedName).NotTo(Equal(name))

		f.Report(ctx, resolved)
		Expect(reports.Get(ctx, client.ObjectKey{Name: resolvedName}, &v1alpha1.IncidentReport{})).To(Succeed())

		// Step 2 created nothing: the report of step 1 stays, and the run has two reports.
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
})
