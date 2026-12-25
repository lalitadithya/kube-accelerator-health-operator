package app_test

import (
	"context"
	"errors"
	"net/http"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fieldManager is the field manager of the creates of the specs.
const fieldManager = "apiserver-specs"

// newReport returns a report of a failure of the node, as a writer sends it: a spec, and no metadata.
func newReport(nodeName string) *incidentv1alpha1.IncidentReport {
	return &incidentv1alpha1.IncidentReport{
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node: nodeName,
			Impacts: []incidentv1alpha1.ReportImpact{{
				Scope:         incidentv1alpha1.ScopeNode,
				ComponentKind: "node",
				Name:          nodeName,
			}},
			Agent:          "monitors/health-check",
			Reason:         "DeviceFellOffBus",
			Status:         incidentv1alpha1.ReportStatusCritical,
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"}},
			Measurements: map[string]runtime.RawExtension{
				"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
			},
			ValidationTests: []string{"dcgm-diag-test"},
		},
	}
}

// createReport creates report as the user of config, and returns the status code and the result.
func createReport(
	ctx context.Context,
	config *rest.Config,
	report *incidentv1alpha1.IncidentReport,
) (int, *incidentv1alpha1.IncidentReport, error) {
	result := groupClient(config).
		Post().
		Resource("incidentreports").
		Param("fieldManager", fieldManager).
		Body(report).
		Do(ctx)

	var code int
	result.StatusCode(&code)

	created := &incidentv1alpha1.IncidentReport{}

	return code, created, result.Into(created)
}

// uuidV7Name matches the name that the apiserver gives to a report: a UUIDv7 in lowercase, which sorts by time.
const uuidV7Name = `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`

// getReport gets the report with the name as the user of config.
func getReport(ctx context.Context, config *rest.Config, name string) (*incidentv1alpha1.IncidentReport, error) {
	report := &incidentv1alpha1.IncidentReport{}
	err := groupClient(config).
		Get().
		Resource("incidentreports").
		Name(name).
		Do(ctx).
		Into(report)

	return report, err
}

var _ = Describe("The apiserver, as the API that accepts the IncidentReports", func() {
	It("creates a report for a user with the writer role: 201, a UUIDv7 as the name, and the metadata",
		func(ctx SpecContext) {
			report := newReport("node-create")

			code, created, err := createReport(ctx, writer, report)
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusCreated))

			Expect(created.Name).To(MatchRegexp(uuidV7Name))
			Expect(created.Annotations).To(BeEmpty())
			Expect(created.UID).NotTo(BeEmpty())
			Expect(created.CreationTimestamp.Time).To(BeTemporally("==", now))
			Expect(created.ResourceVersion).NotTo(BeEmpty())
			Expect(created.Spec).To(BeComparableTo(report.Spec))

			Expect(created.ManagedFields).To(ConsistOf(And(
				HaveField("Manager", fieldManager),
				HaveField("Operation", metav1.ManagedFieldsOperationUpdate),
			)))
		},
	)

	It("refuses a report with the name of a stored report: the reply is AlreadyExists, and it writes nothing",
		func(ctx SpecContext) {
			_, created, err := createReport(ctx, writer, newReport("node-exists"))
			Expect(err).NotTo(HaveOccurred())

			before, err := listReports(reader, nil)
			Expect(err).NotTo(HaveOccurred())

			report := newReport("node-exists-again")
			report.Name = created.Name

			code, _, err := createReport(ctx, writer, report)
			Expect(code).To(Equal(http.StatusConflict))
			Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

			after, err := listReports(reader, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(after.ResourceVersion).To(Equal(before.ResourceVersion), "the revision moved")

			got, err := getReport(ctx, reader, created.Name)
			Expect(err).NotTo(HaveOccurred())
			Expect(got.Spec).To(BeComparableTo(created.Spec))
		},
	)

	It("refuses a report with a name that is not a UUIDv7, such as a UUID of version 4: the reply is Invalid",
		func(ctx SpecContext) {
			report := newReport("node-named")
			report.Name = "3f6c2a9e-8b1d-4e7f-a052-9c4d1e6b7a38"

			code, _, err := createReport(ctx, writer, report)
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("must be a UUIDv7")))
		},
	)

	It("refuses a report that the checks refuse, with the error of each field", func(ctx SpecContext) {
		report := newReport("node-invalid")
		report.Spec.Node = ""
		report.Spec.Agent = ""
		report.Spec.Reason = "device-fell-off-bus"
		report.Spec.Status = "Critical"
		report.Spec.Impacts[0].ComponentKind = "Node"

		code, _, err := createReport(ctx, writer, report)
		Expect(code).To(Equal(http.StatusUnprocessableEntity))

		var status apierrors.APIStatus
		Expect(errors.As(err, &status)).To(BeTrue(), "%v", err)
		Expect(status.Status().Details.Causes).To(ConsistOf(
			HaveField("Field", "spec.node"),
			HaveField("Field", "spec.agent"),
			HaveField("Field", "spec.reason"),
			HaveField("Field", "spec.status"),
			HaveField("Field", "spec.impacts[0].componentKind"),
		))
	})
})
