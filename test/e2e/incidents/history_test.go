//go:build e2e

package incidents

import (
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/test/e2e/framework"
)

// reportsClient returns a client of the IncidentReports of the apiserver, through the kube-apiserver. The scheme of the
// framework has only the types of Kubernetes and of the CRDs of the pipeline, so the client has its own scheme.
func reportsClient() client.Client {
	GinkgoHelper()

	scheme := runtime.NewScheme()
	Expect(v1alpha1.AddIncidentReportsToScheme(scheme)).To(Succeed())

	c, err := client.New(f.Config, client.Options{Scheme: scheme})
	Expect(err).NotTo(HaveOccurred())

	return c
}

// reportName returns the name that the apiserver gives to the IncidentReport of the incident.
func reportName(incident *framework.IncidentBuilder) string {
	GinkgoHelper()

	name, err := framework.ReportName(incident)
	Expect(err).NotTo(HaveOccurred())

	return name
}

// The history runs in each replica of the apiserver. Each replica writes the incidents that its incident service
// accepts to its storage of the IncidentReports, in the same process. The specs need no policy, and they do not stop
// the apiserver: while its APIService is not Available, the namespaces of the other specs cannot go.
var _ = Describe("The history of the incident service", func() {
	It("creates an IncidentReport after the Incident, writes nothing for the same report, and adds one for the end "+
		"of the failure", func(ctx SpecContext) {
		node := f.SelectNode(ctx, framework.KWOK)
		reports := reportsClient()

		// The apiserver keeps its reports at least while its pod runs, and in MongoDB longer. The measurement with the
		// run gives the reports of this run their own names.
		run := string(uuid.NewUUID())
		failure := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run))
		name := reportName(failure)

		By("Step 1: a report creates the Incident, and soon after the IncidentReport with the name of the hash")
		f.Report(ctx, failure)

		_, err := f.GetIncident(ctx, node)
		Expect(err).NotTo(HaveOccurred())

		created := &v1alpha1.IncidentReport{}
		Eventually(ctx, func() error {
			return reports.Get(ctx, client.ObjectKey{Name: name}, created)
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		Expect(created.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, HavePrefix(name)))
		Expect(created.Spec.Impact).To(Equal(v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNode,
			ComponentKind: "node", Name: node, Node: node}))
		Expect(created.Spec.Agent).To(Equal(framework.DefaultAgent))
		Expect(created.Spec.Reason).To(Equal(framework.DefaultReason))
		Expect(created.Spec.Status).To(Equal(v1alpha1.ReportStatusCritical))
		Expect(created.Spec.RecoveryLadder).To(Equal([]v1alpha1.ReportRecoveryStep{
			{Scope: v1alpha1.ReportScopeNode, SuggestedAction: framework.DefaultAction}}))
		Expect(string(created.Spec.Measurements["run"].Raw)).To(MatchJSON(
			`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` + run + `"}`))

		By("Step 2: the same report again writes nothing")
		f.Report(ctx, failure)

		By("Step 3: the end of the failure adds a second IncidentReport")
		resolved := framework.NewIncident(node).WithMeasurement("run", wrapperspb.String(run)).Resolved()
		resolvedName := reportName(resolved)
		Expect(resolvedName).NotTo(Equal(name))

		f.Report(ctx, resolved)

		Eventually(ctx, func() error {
			return reports.Get(ctx, client.ObjectKey{Name: resolvedName}, &v1alpha1.IncidentReport{})
		}).WithTimeout(framework.Timeout).WithPolling(framework.Interval).Should(Succeed())

		// The history writes the reports of a node in order, so the report of step 2 came before the report of step 3.
		// It wrote nothing: the apiserver still has the report of step 1, and two reports of the run.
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
