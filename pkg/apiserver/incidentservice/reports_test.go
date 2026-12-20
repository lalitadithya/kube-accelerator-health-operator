package incidentservice

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"sync"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// refusedReason is the reason of the incidents whose reports the admission policy of a spec refuses.
const refusedReason = "RefusedByThePolicy"

// uuidName matches the name that the service gives to a report: a UUID in lowercase.
const uuidName = `^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`

// logRecorder keeps the lines that its logger writes.
type logRecorder struct {
	// mu guards lines.
	mu sync.Mutex
	// lines are the lines that the logger wrote.
	lines []string
}

// logger returns a logger that writes to the recorder.
func (r *logRecorder) logger() logr.Logger {
	return funcr.New(func(_, args string) {
		r.mu.Lock()
		defer r.mu.Unlock()

		r.lines = append(r.lines, args)
	}, funcr.Options{Verbosity: 4})
}

// Lines returns the lines that the logger wrote.
func (r *logRecorder) Lines() []string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]string(nil), r.lines...)
}

// reportOf returns the IncidentReport of the incident, as the service creates it.
func reportOf(incident *incidentv1.Incident) *v1alpha1.IncidentReport {
	GinkgoHelper()

	want, err := convert.IncidentReport(incident)
	Expect(err).NotTo(HaveOccurred())

	return want
}

// specJSON returns the JSON value of a spec, which a comparison reads with no order of the keys.
func specJSON(spec v1alpha1.IncidentReportSpec) any {
	GinkgoHelper()

	data, err := json.Marshal(spec)
	Expect(err).NotTo(HaveOccurred())

	var value any
	Expect(json.Unmarshal(data, &value)).To(Succeed())

	return value
}

// reportsOf returns the IncidentReports of the API server with the spec of the incident.
func reportsOf(ctx context.Context, incident *incidentv1.Incident) []v1alpha1.IncidentReport {
	GinkgoHelper()

	want := specJSON(reportOf(incident).Spec)
	list := &v1alpha1.IncidentReportList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var reports []v1alpha1.IncidentReport

	for _, report := range list.Items {
		if reflect.DeepEqual(specJSON(report.Spec), want) {
			reports = append(reports, report)
		}
	}

	return reports
}

// expectReport returns a report of the incident, and checks its UUID name and the field manager of the service.
func expectReport(ctx context.Context, incident *incidentv1.Incident) *v1alpha1.IncidentReport {
	GinkgoHelper()

	reports := reportsOf(ctx, incident)
	Expect(reports).NotTo(BeEmpty(), "the reports of %s", incident.GetReason())

	for _, report := range reports {
		Expect(report.Name).To(MatchRegexp(uuidName))
		Expect(report.ManagedFields).To(ContainElement(HaveField("Manager", FieldManager)))
	}

	return &reports[0]
}

// lostReportsOf returns the count of the lost reports of the reason, in the metric of the service.
func lostReportsOf(reason string) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(lostReports.WithLabelValues(reason))
	Expect(err).NotTo(HaveOccurred())

	return value
}

// expectNoReport checks that the API server has no IncidentReport of the incident.
func expectNoReport(ctx context.Context, incident *incidentv1.Incident) {
	GinkgoHelper()

	Expect(reportsOf(ctx, incident)).To(BeEmpty(), "the reports of %s", incident.GetReason())
}

// createdTwice returns a client of the suite that sends each create of an IncidentReport twice, as a retry does.
func createdTwice() client.Client {
	return interceptor.NewClient(env.Client, interceptor.Funcs{Create: func(ctx context.Context, c client.WithWatch,
		obj client.Object, opts ...client.CreateOption) error {
		if _, ok := obj.(*v1alpha1.IncidentReport); ok {
			if err := c.Create(ctx, obj.DeepCopyObject().(client.Object), opts...); err != nil {
				return err
			}
		}

		return c.Create(ctx, obj, opts...)
	}})
}

// refuseReports adds a ValidatingAdmissionPolicy that refuses the reports of refusedReason, and waits until it applies.
func refuseReports(ctx context.Context) {
	GinkgoHelper()

	name := uniqueName("refuse-reports")
	policy := &admissionregistrationv1.ValidatingAdmissionPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicySpec{
			FailurePolicy: ptr.To(admissionregistrationv1.Fail),
			MatchConstraints: &admissionregistrationv1.MatchResources{
				ResourceRules: []admissionregistrationv1.NamedRuleWithOperations{{
					RuleWithOperations: admissionregistrationv1.RuleWithOperations{
						Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
						Rule: admissionregistrationv1.Rule{APIGroups: []string{v1alpha1.GroupVersion.Group},
							APIVersions: []string{"*"}, Resources: []string{"incidentreports"}},
					},
				}},
			},
			Validations: []admissionregistrationv1.Validation{{
				Expression: "object.spec.reason != '" + refusedReason + "'", Message: "the policy refuses the report"}},
		},
	}
	binding := &admissionregistrationv1.ValidatingAdmissionPolicyBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: admissionregistrationv1.ValidatingAdmissionPolicyBindingSpec{PolicyName: name,
			ValidationActions: []admissionregistrationv1.ValidationAction{admissionregistrationv1.Deny}},
	}

	for _, object := range []client.Object{policy, binding} {
		Expect(env.Client.Create(ctx, object)).To(Succeed())
		DeferCleanup(func(ctx SpecContext) {
			Expect(client.IgnoreNotFound(env.Client.Delete(ctx, object))).To(Succeed())
		})
	}

	probe := reportOf(failure(uniqueName("probe"), refusedReason))
	Eventually(ctx, func() error {
		return env.Client.Create(ctx, probe.DeepCopy(), client.DryRunAll)
	}).Should(MatchError(ContainSubstring("the policy refuses the report")))
}

var _ = Describe("The IncidentReports of the incident service", func() {
	It("creates a report with a UUID name for each incident of the batch", func(ctx SpecContext) {
		name := uniqueName("reports")
		createNode(ctx, name)
		cleanupIncident(name)

		gone, ecc := failure(name, "DeviceFellOffBus"), failure(name, "GpuDoubleBitEccError")
		Expect(reportAgain(ctx, newService(true), gone, ecc)).To(Succeed())

		Expect(getIncident(ctx, name).Spec.Incidents).NotTo(BeEmpty())
		expectReport(ctx, gone)
		expectReport(ctx, ecc)
	})

	It("creates the report of a batch that changes no Incident, and a new report for each resend",
		func(ctx SpecContext) {
			name := uniqueName("resend")
			createNode(ctx, name)
			cleanupIncident(name)

			incident := failure(name, "DeviceFellOffBus")
			Expect(report(ctx, newService(false), incident)).To(Succeed())

			Expect(report(ctx, newService(true), incident)).To(Succeed())
			first := expectReport(ctx, incident)
			Expect(reportsOf(ctx, incident)).To(HaveLen(1))

			Expect(report(ctx, newService(true), incident)).To(Succeed())
			Expect(reportsOf(ctx, incident)).To(ConsistOf(HaveField("Name", first.Name),
				HaveField("Name", Not(Equal(first.Name)))))
		})

	It("creates no report with the history off", func(ctx SpecContext) {
		name := uniqueName("off")
		createNode(ctx, name)
		cleanupIncident(name)

		incident := failure(name, "DeviceFellOffBus")
		Expect(reportAgain(ctx, newService(false), incident)).To(Succeed())

		Expect(getIncident(ctx, name).Spec.Incidents).NotTo(BeEmpty())
		expectNoReport(ctx, incident)
	})

	It("creates the report of each incident of a batch whose write fails before the write of an Incident, and then "+
		"replies Unavailable", func(ctx SpecContext) {
		missing := uniqueName("missing")
		cleanupIncident(missing)

		gone, ecc := failure(missing, "DeviceFellOffBus"), failure(missing, "GpuDoubleBitEccError")
		Expect(report(ctx, newService(true), gone, ecc)).To(beUnavailable(ErrNoNode.Error()))

		expectReport(ctx, gone)
		expectReport(ctx, ecc)
	})

	It("accepts a report that exists: AlreadyExists is a success", func(ctx SpecContext) {
		name := uniqueName("exists")
		createNode(ctx, name)
		cleanupIncident(name)

		incident := failure(name, "DeviceFellOffBus")
		Expect(report(ctx, newService(false), incident)).To(Succeed())

		failed := lostReportsOf(lostFailed)
		recorder := &logRecorder{}
		service := NewIncidentService(createdTwice(), env.Client, true, nil)
		Expect(report(klog.NewContext(ctx, recorder.logger()), service, incident)).To(Succeed())

		Expect(reportsOf(ctx, incident)).To(HaveLen(1))
		Expect(recorder.Lines()).To(ContainElement(ContainSubstring("The IncidentReport exists")))
		Expect(recorder.Lines()).NotTo(ContainElement(ContainSubstring("Failed to create")))
		Expect(lostReportsOf(lostFailed)).To(Equal(failed))
	})

	It("logs and counts a report that fails, with its node and its name, replies OK, and creates the other reports",
		func(ctx SpecContext) {
			refuseReports(ctx)

			name := uniqueName("refused")
			createNode(ctx, name)
			cleanupIncident(name)

			failed := lostReportsOf(lostFailed)
			refused, ecc := failure(name, refusedReason), failure(name, "GpuDoubleBitEccError")
			recorder := &logRecorder{}
			Expect(reportAgain(klog.NewContext(ctx, recorder.logger()), newService(true), refused, ecc)).To(Succeed())

			expectNoReport(ctx, refused)
			expectReport(ctx, ecc)
			Expect(recorder.Lines()).To(ContainElement(And(ContainSubstring("Failed to create an IncidentReport"),
				ContainSubstring(`"node"="`+name+`"`), MatchRegexp(`"incidentReport"="[0-9a-f-]{36}"`))))
			Expect(strings.Join(recorder.Lines(), "\n")).To(ContainSubstring("the policy refuses the report"))
			Expect(lostReportsOf(lostFailed)).To(BeNumerically(">=", failed+1))
		})
})

// The service checks each report with the validation of the apiserver, so the CRD stops only the other writers.
var _ = Describe("The CRD of the IncidentReports", func() {
	It("keeps the spec of a report, and refuses an impact with two identifiers", func(ctx SpecContext) {
		stored := reportOf(failure(uniqueName("crd"), "DeviceFellOffBus"))
		Expect(env.Client.Create(ctx, stored)).To(Succeed())

		changed := stored.DeepCopy()
		changed.Spec.Reason = "AnotherReason"
		Expect(env.Client.Update(ctx, changed)).To(MatchError(ContainSubstring("spec is immutable")))

		twoIdentifiers := reportOf(failure(uniqueName("crd"), "DeviceFellOffBus"))
		twoIdentifiers.Spec.Impact.ID = "gpu-1a2b"
		Expect(env.Client.Create(ctx, twoIdentifiers)).To(MatchError(And(ContainSubstring("spec.impact"),
			ContainSubstring("failed rule"))))
	})
})
