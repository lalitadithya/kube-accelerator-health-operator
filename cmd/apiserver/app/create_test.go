package app_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// fieldManager is the field manager of the creates of the specs.
const fieldManager = "apiserver-specs"

// newReport returns a report of a failure of the node, as a writer sends it: a spec, and no metadata. The specs share
// the apiserver of the creates, so each spec uses its own node, and thus its own report.
func newReport(node string) *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{Spec: v1alpha1.IncidentReportSpec{
		Impact:         v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNode, ComponentKind: "node", Name: node, Node: node},
		Agent:          "health-check",
		Reason:         "DeviceFellOffBus",
		Status:         v1alpha1.ReportStatusCritical,
		RecoveryLadder: []v1alpha1.ReportRecoveryStep{{Scope: v1alpha1.ReportScopeNode, SuggestedAction: "REBOOT"}},
		Measurements: map[string]runtime.RawExtension{
			"xid": {Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`)},
		},
		StartTime:       &metav1.Time{Time: now.Add(-time.Minute)},
		ValidationTests: []string{"dcgm-diag-test"},
	}}
}

// createReport creates report as the user of config, with the field manager of the specs and the query parameters.
// It returns the status code of the reply, and the created report or the error.
func createReport(ctx context.Context, config *rest.Config, report *v1alpha1.IncidentReport,
	params map[string]string) (int, *v1alpha1.IncidentReport, error) {
	request := groupClient(config).Post().Resource("incidentreports").Param("fieldManager", fieldManager)
	for key, value := range params {
		request = request.Param(key, value)
	}

	result := request.Body(report).Do(ctx)

	var code int
	result.StatusCode(&code)

	created := &v1alpha1.IncidentReport{}

	return code, created, result.Into(created)
}

// hashOf returns the hash of the spec of report.
func hashOf(report *v1alpha1.IncidentReport) string {
	GinkgoHelper()

	hash, err := v1alpha1.Hash(&report.Spec)
	Expect(err).NotTo(HaveOccurred())

	return hash
}

// getReport gets the report with the name as the user of config.
func getReport(ctx context.Context, config *rest.Config, name string) (*v1alpha1.IncidentReport, error) {
	report := &v1alpha1.IncidentReport{}

	return report, groupClient(config).Get().Resource("incidentreports").Name(name).Do(ctx).Into(report)
}

var _ = Describe("The apiserver, as the API that accepts the IncidentReports", func() {
	It("creates a report for a user with the writer role: 201, the hash as the name, and the metadata",
		func(ctx SpecContext) {
			report := newReport("node-create")

			code, created, err := createReport(ctx, writer, report, nil)
			Expect(err).NotTo(HaveOccurred())
			Expect(code).To(Equal(http.StatusCreated))

			hash := hashOf(report)
			Expect(created.Name).To(HaveLen(7))
			Expect(created.Name).To(Equal(hash[:v1alpha1.NameLength]))
			Expect(created.Annotations).To(HaveKeyWithValue(v1alpha1.HashAnnotation, hash))
			Expect(created.UID).NotTo(BeEmpty())
			Expect(created.CreationTimestamp.Time).To(BeTemporally("==", now))
			Expect(created.ResourceVersion).NotTo(BeEmpty())
			Expect(created.Spec).To(BeComparableTo(report.Spec))

			// The field manager of the server reads the OpenAPI schema of the report, measurements included.
			Expect(created.ManagedFields).To(ConsistOf(And(HaveField("Manager", fieldManager),
				HaveField("Operation", metav1.ManagedFieldsOperationUpdate))))
		})

	It("lets a reader get and list a created report, and kubectl print it", func(ctx SpecContext) {
		_, created, err := createReport(ctx, writer, newReport("node-read"), nil)
		Expect(err).NotTo(HaveOccurred())

		got, err := getReport(ctx, reader, created.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.UID).To(Equal(created.UID))
		Expect(got.Spec).To(BeComparableTo(created.Spec))

		list, err := listReports(reader, map[string]string{"fieldSelector": "metadata.name=" + created.Name})
		Expect(err).NotTo(HaveOccurred())
		Expect(reportNames(list)).To(Equal([]string{created.Name}))

		code, body := get(ctx, reader, groupVersionPath+"/incidentreports/"+created.Name, tableMediaType)
		Expect(code).To(Equal(http.StatusOK), string(body))
		Expect(table(body).Rows).To(ConsistOf(HaveField("Cells", Equal([]any{created.Name, "node-read",
			"health-check", "DeviceFellOffBus", "CRITICAL", "0s", "node/node-read", "REBOOT"}))))
	})

	It("writes nothing for a heartbeat with another startTime: the reply is AlreadyExists", func(ctx SpecContext) {
		_, created, err := createReport(ctx, writer, newReport("node-heartbeat"), nil)
		Expect(err).NotTo(HaveOccurred())

		before, err := listReports(reader, nil)
		Expect(err).NotTo(HaveOccurred())

		heartbeat := newReport("node-heartbeat")
		heartbeat.Spec.StartTime = &metav1.Time{Time: now}

		code, _, err := createReport(ctx, writer, heartbeat, nil)
		Expect(code).To(Equal(http.StatusConflict))
		Expect(apierrors.IsAlreadyExists(err)).To(BeTrue(), "%v", err)

		after, err := listReports(reader, nil)
		Expect(err).NotTo(HaveOccurred())
		Expect(after.ResourceVersion).To(Equal(before.ResourceVersion), "the revision moved")

		got, err := getReport(ctx, reader, created.Name)
		Expect(err).NotTo(HaveOccurred())
		Expect(got.Spec.StartTime.Time).To(BeTemporally("==", created.Spec.StartTime.Time))
	})

	It("refuses a report with a name that is not its hash: the reply is Invalid, with the name of the hash",
		func(ctx SpecContext) {
			report := newReport("node-named")
			report.Name = "report-1"

			code, _, err := createReport(ctx, writer, report, nil)
			Expect(code).To(Equal(http.StatusUnprocessableEntity))
			Expect(apierrors.IsInvalid(err)).To(BeTrue(), "%v", err)
			Expect(err).To(MatchError(ContainSubstring("must be " + hashOf(report)[:v1alpha1.NameLength])))
		})

	It("refuses a report that the checks refuse, with the error of each field", func(ctx SpecContext) {
		report := newReport("node-invalid")
		report.Spec.Agent = ""
		report.Spec.Status = "Critical"

		code, _, err := createReport(ctx, writer, report, nil)
		Expect(code).To(Equal(http.StatusUnprocessableEntity))

		var status apierrors.APIStatus
		Expect(errors.As(err, &status)).To(BeTrue(), "%v", err)
		Expect(status.Status().Details.Causes).To(ConsistOf(HaveField("Field", "spec.agent"),
			HaveField("Field", "spec.status")))
	})

	It("writes nothing for kubectl create --dry-run=server", func(ctx SpecContext) {
		report := newReport("node-dry-run")

		code, created, err := createReport(ctx, writer, report, map[string]string{"dryRun": metav1.DryRunAll})
		Expect(err).NotTo(HaveOccurred())
		Expect(code).To(Equal(http.StatusCreated))
		Expect(created.Name).To(Equal(hashOf(report)[:v1alpha1.NameLength]))
		Expect(created.ResourceVersion).To(BeEmpty())

		_, err = getReport(ctx, reader, created.Name)
		Expect(apierrors.IsNotFound(err)).To(BeTrue(), "%v", err)
	})

	// A report has no status. The decoder of the server removes a status, as other fields that the type does not have.
	// With the field validation Strict, the default of kubectl, it refuses it.
	It("drops a status, or refuses it with the field validation Strict", func(ctx SpecContext) {
		report := newReport("node-status")
		report.SetGroupVersionKind(v1alpha1.APIGroupVersion.WithKind("IncidentReport"))

		data, err := json.Marshal(report)
		Expect(err).NotTo(HaveOccurred())

		var body map[string]any
		Expect(json.Unmarshal(data, &body)).To(Succeed())
		body["status"] = map[string]any{"phase": "Remediated"}

		data, err = json.Marshal(body)
		Expect(err).NotTo(HaveOccurred())

		post := func(fieldValidation string) rest.Result {
			return groupClient(writer).Post().Resource("incidentreports").Param("fieldValidation", fieldValidation).
				SetHeader("Content-Type", "application/json").Body(data).Do(ctx)
		}

		err = post(metav1.FieldValidationStrict).Error()
		Expect(apierrors.IsBadRequest(err)).To(BeTrue(), "%v", err)
		Expect(err).To(MatchError(ContainSubstring(`unknown field "status"`)))

		raw, err := post(metav1.FieldValidationWarn).Raw()
		Expect(err).NotTo(HaveOccurred())

		var created map[string]any
		Expect(json.Unmarshal(raw, &created)).To(Succeed())
		Expect(created).To(HaveKeyWithValue("metadata", HaveKeyWithValue("name", hashOf(report)[:v1alpha1.NameLength])))
		Expect(created).NotTo(HaveKey("status"))
	})

	It("forbids a create for a user with only the reader role", func(ctx SpecContext) {
		code, _, err := createReport(ctx, reader, newReport("node-forbidden"), nil)
		Expect(code).To(Equal(http.StatusForbidden))
		Expect(apierrors.IsForbidden(err)).To(BeTrue(), "%v", err)
	})
})
