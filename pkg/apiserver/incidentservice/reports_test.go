package incidentservice

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/types/known/timestamppb"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/component-base/metrics/testutil"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// refusedReason is the reason of the incidents whose reports the admission policy of a spec refuses.
const refusedReason = "RefusedByThePolicy"

// logRecorder keeps the lines that its logger writes.
type logRecorder struct {
	mu    sync.Mutex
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

// getReport reads the IncidentReport of the incident from the API server. The error is NotFound when it does not
// exist.
func getReport(ctx context.Context, incident *incidentv1.Incident) (*v1alpha1.IncidentReport, error) {
	report := &v1alpha1.IncidentReport{}

	return report, env.Client.Get(ctx, client.ObjectKey{Name: reportOf(incident).Name}, report)
}

// expectReport checks that the API server has the IncidentReport of the incident. The report has the spec and the
// annotation of the hash that the service sets, and the field manager of the service.
func expectReport(ctx context.Context, incident *incidentv1.Incident) *v1alpha1.IncidentReport {
	GinkgoHelper()

	want := reportOf(incident)

	got, err := getReport(ctx, incident)
	Expect(err).NotTo(HaveOccurred())
	Expect(got.Name).To(HaveLen(12))
	Expect(got.Spec).To(BeComparableTo(want.Spec))
	Expect(got.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, want.Annotations[v1alpha1.HashAnnotation]))
	Expect(got.ManagedFields).To(ContainElement(HaveField("Manager", FieldManager)))

	return got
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

	_, err := getReport(ctx, incident)
	Expect(apierrors.IsNotFound(err)).To(BeTrue(), "the report of %s: %v", incident.GetReason(), err)
}

// refuseReports adds a ValidatingAdmissionPolicy that refuses the IncidentReports with the reason refusedReason, and
// waits until the API server applies it.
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

	// The dry run of a refused report writes nothing.
	probe := reportOf(failure(uniqueName("probe"), refusedReason))
	Eventually(ctx, func() error {
		return env.Client.Create(ctx, probe.DeepCopy(), client.DryRunAll)
	}).Should(MatchError(ContainSubstring("the policy refuses the report")))
}

// The report path creates the reports next to the incident path. After the write of an Incident, the reply can stop
// it. Thus the specs check the reports after reportAgain: the second batch changes no Incident, so its reply waits for
// its reports.
var _ = Describe("The IncidentReports of the incident service", func() {
	It("creates a report of 12 characters for each incident of the batch", func(ctx SpecContext) {
		name := uniqueName("reports")
		createNode(ctx, name)
		cleanupIncident(name)

		gone, ecc := failure(name, "DeviceFellOffBus"), failure(name, "GpuDoubleBitEccError")
		Expect(reportAgain(ctx, newService(true), gone, ecc)).To(Succeed())

		Expect(getIncident(ctx, name).Spec.Incidents).NotTo(BeEmpty())
		expectReport(ctx, gone)
		expectReport(ctx, ecc)
	})

	// A health check sends its report again, for example after a restart. The batch changes no Incident, but it gets
	// its report: the same name, so it adds none when the report exists.
	It("creates the report of a batch that changes no Incident, and an identical resend adds no report",
		func(ctx SpecContext) {
			name := uniqueName("resend")
			createNode(ctx, name)
			cleanupIncident(name)

			incident := failure(name, "DeviceFellOffBus")
			Expect(reportAgain(ctx, newService(true), incident)).To(Succeed())
			Expect(env.Client.Delete(ctx, expectReport(ctx, incident))).To(Succeed())

			Expect(report(ctx, newService(true), incident)).To(Succeed())
			created := expectReport(ctx, incident)

			Expect(report(ctx, newService(true), incident)).To(Succeed())
			Expect(expectReport(ctx, incident).ResourceVersion).To(Equal(created.ResourceVersion))
		})

	It("gives a new occurrence of a failure, with a new start time, a report of its own", func(ctx SpecContext) {
		name := uniqueName("occurrence")
		createNode(ctx, name)
		cleanupIncident(name)

		service := newService(true)
		start := time.Date(2026, time.December, 18, 12, 0, 0, 0, time.UTC)

		first := failure(name, "DeviceFellOffBus")
		first.StartTimestampUtc = timestamppb.New(start)
		second := failure(name, "DeviceFellOffBus")
		second.StartTimestampUtc = timestamppb.New(start.Add(time.Hour))

		Expect(reportAgain(ctx, service, first)).To(Succeed())
		Expect(reportAgain(ctx, service, recovery(name, "DeviceFellOffBus"))).To(Succeed())
		Expect(reportAgain(ctx, service, second)).To(Succeed())

		Expect(expectReport(ctx, first).Name).NotTo(Equal(expectReport(ctx, second).Name))
		expectReport(ctx, recovery(name, "DeviceFellOffBus"))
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

	// The batch writes no Incident, so the reply waits for the reports.
	It("creates the report of each incident of a batch whose write fails before the write of an Incident, and then "+
		"replies Unavailable", func(ctx SpecContext) {
		missing := uniqueName("missing")
		cleanupIncident(missing)

		gone, ecc := failure(missing, "DeviceFellOffBus"), failure(missing, "GpuDoubleBitEccError")
		Expect(report(ctx, newService(true), gone, ecc)).To(beUnavailable(ErrNoNode.Error()))

		expectReport(ctx, gone)
		expectReport(ctx, ecc)
	})

	// Another replica can create the same report: the same name is the same hash, so the report exists.
	It("accepts a report that exists: AlreadyExists is a success", func(ctx SpecContext) {
		name := uniqueName("exists")
		createNode(ctx, name)
		cleanupIncident(name)

		incident := failure(name, "DeviceFellOffBus")
		Expect(env.Client.Create(ctx, reportOf(incident))).To(Succeed())

		failed := lostReportsOf(lostFailed)
		recorder := &logRecorder{}
		Expect(reportAgain(klog.NewContext(ctx, recorder.logger()), newService(true), incident)).To(Succeed())

		Expect(getIncident(ctx, name).Spec.Incidents).NotTo(BeEmpty())
		Expect(recorder.Lines()).NotTo(ContainElement(ContainSubstring("Failed to create")))
		Expect(lostReportsOf(lostFailed)).To(Equal(failed))
	})

	// A failed report does not fail the reply: the plugin would send the batch again for no gain. The log and the
	// metric of the lost reports tell of it.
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
				ContainSubstring(`"node"="`+name+`"`),
				ContainSubstring(`"incidentReport"="`+reportOf(refused).Name+`"`))))
			Expect(strings.Join(recorder.Lines(), "\n")).To(ContainSubstring("the policy refuses the report"))
			Expect(lostReportsOf(lostFailed)).To(BeNumerically(">=", failed+1))
		})
})

// The CRD of the IncidentReports checks what its markers can express. The service checks each report with the
// validation of the apiserver first, so the CRD stops only the other writers.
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
