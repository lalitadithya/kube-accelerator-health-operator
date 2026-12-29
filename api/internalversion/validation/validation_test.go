package validation

import (
	"fmt"
	"slices"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation/field"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// reportName is the name of the reports of the specs: a UUIDv7 in lowercase.
const reportName = "019b5a3e-8b1d-7e7f-a052-9c4d1e6b7a38"

// measurement returns a measurement with an Int64Value.
func measurement(value int) runtime.RawExtension {
	return runtime.RawExtension{
		Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"%d"}`, value),
	}
}

// validReport returns a valid report with each field set: a double bit ECC error of a GPU.
func validReport() *incidentv1alpha1.IncidentReport {
	return &incidentv1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: reportName},
		Spec: incidentv1alpha1.IncidentReportSpec{
			Node:   "node-1",
			Agent:  "monitors/gpu-health-monitor",
			Reason: "GpuDoubleBitEccError",
			Status: incidentv1alpha1.ReportStatusCritical,
			Impacts: []incidentv1alpha1.ReportImpact{
				{
					Scope:         incidentv1alpha1.ScopeDevice,
					ComponentKind: "gpu",
					ID:            "gpu-1a2b",
				},
			},
			RecoveryLadder: []incidentv1alpha1.RecoveryStep{
				{Scope: incidentv1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"},
			},
			Measurements:    map[string]runtime.RawExtension{"xid": measurement(48)},
			ValidationTests: []string{"dcgm-diag"},
		},
	}
}

// long returns a string of length bytes.
func long(length int) string {
	return strings.Repeat("a", length)
}

var _ = Describe("The checks of a new IncidentReport", func() {
	It("accept a report with only the node, the agent, the reason and the status", func() {
		report := &incidentv1alpha1.IncidentReport{
			ObjectMeta: metav1.ObjectMeta{Name: reportName},
			Spec: incidentv1alpha1.IncidentReportSpec{
				Node:   "node-1",
				Agent:  "monitors/health-check",
				Reason: "DeviceFellOffBus",
				Status: incidentv1alpha1.ReportStatusResolved,
			},
		}

		Expect(ValidateIncidentReport(report)).To(BeEmpty())
	})

	It("accept each string, list and map at its limit", func() {
		longestImpact := incidentv1alpha1.ReportImpact{
			Scope:         incidentv1alpha1.ScopeNodeGroup,
			ComponentKind: strings.Repeat("z", MaxTokenLength),
			Label:         long(MaxLabelLength),
		}
		longestStep := incidentv1alpha1.RecoveryStep{Scope: incidentv1alpha1.ScopeNode, Action: long(MaxTokenLength)}

		report := validReport()
		report.Spec.Node = strings.Repeat("a.", MaxNameLength/2) + "a"
		report.Spec.Agent = "monitors/" + long(MaxAgentLength-len("monitors/"))
		report.Spec.Reason = "A" + long(MaxReasonLength-1)
		report.Spec.Impacts = slices.Repeat([]incidentv1alpha1.ReportImpact{longestImpact}, MaxReportImpacts)
		report.Spec.RecoveryLadder = slices.Repeat([]incidentv1alpha1.RecoveryStep{longestStep}, MaxSteps)
		report.Spec.ValidationTests = slices.Repeat([]string{long(MaxNameLength)}, MaxTests)
		report.Spec.Measurements = map[string]runtime.RawExtension{}

		for i := range MaxMeasurements - 1 {
			report.Spec.Measurements[fmt.Sprint(i)] = measurement(i)
		}

		prefix := `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"`
		report.Spec.Measurements[long(MaxTokenLength)] = runtime.RawExtension{
			Raw: []byte(prefix + long(MaxMeasurementBytes-len(prefix)-2) + `"}`),
		}

		Expect(report.Spec.Node).To(HaveLen(MaxNameLength))
		Expect(report.Spec.Measurements[long(MaxTokenLength)].Raw).To(HaveLen(MaxMeasurementBytes))
		Expect(ValidateIncidentReport(report)).To(BeEmpty())
	})

	DescribeTable("refuse a name that is not a UUIDv7 in lowercase",
		func(name string) {
			report := validReport()
			report.Name = name

			Expect(ValidateIncidentReport(report)).To(ConsistOf(And(
				HaveField("Type", field.ErrorTypeInvalid),
				HaveField("Field", "metadata.name"),
				HaveField("Detail", ContainSubstring("must be a UUIDv7 in lowercase")),
			)))
		},
		Entry("a UUID in uppercase", strings.ToUpper(reportName)),
		Entry("a UUID with more characters", reportName+"0"),
	)

	DescribeTable("refuse a report with one error",
		func(change func(*incidentv1alpha1.IncidentReport), errorType field.ErrorType, path string) {
			report := validReport()
			change(report)

			Expect(ValidateIncidentReport(report)).To(ConsistOf(And(HaveField("Type", errorType), HaveField("Field", path))))
		},
		Entry(
			"a generateName: the apiserver sets the name",
			func(report *incidentv1alpha1.IncidentReport) {
				report.GenerateName = "report-"
			},
			field.ErrorTypeForbidden,
			"metadata.generateName",
		),

		Entry(
			"a node that is not a node name",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Node = "Node_1"
			},
			field.ErrorTypeInvalid,
			"spec.node",
		),
		Entry(
			"no reason",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Reason = ""
			},
			field.ErrorTypeRequired,
			"spec.reason",
		),
		Entry(
			"no status",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Status = ""
			},
			field.ErrorTypeRequired,
			"spec.status",
		),
		Entry(
			"no scope of an impact",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts[0].Scope = ""
			},
			field.ErrorTypeRequired,
			"spec.impacts[0].scope",
		),
		Entry(
			"no component kind of an impact",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts[0].ComponentKind = ""
			},
			field.ErrorTypeRequired,
			"spec.impacts[0].componentKind",
		),
		Entry(
			"a scope of an impact that the gRPC API does not have",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts[0].Scope = "RACK"
			},
			field.ErrorTypeNotSupported,
			"spec.impacts[0].scope",
		),

		Entry(
			"an ID and a name of an entity",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts[0].Name = "gpu-0"
			},
			field.ErrorTypeForbidden,
			"spec.impacts[0].name",
		),

		Entry(
			"a step with no scope",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.RecoveryLadder[1].Scope = ""
			},
			field.ErrorTypeRequired,
			"spec.recoveryLadder[1].scope",
		),
		Entry(
			"a step with no action",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.RecoveryLadder[0].Action = ""
			},
			field.ErrorTypeRequired,
			"spec.recoveryLadder[0].action",
		),
		Entry(
			"an action that gives no valid name to the requests of its step",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.RecoveryLadder[0].Action = "vendor:repair"
			},
			field.ErrorTypeInvalid,
			"spec.recoveryLadder[0].action",
		),
		Entry(
			"a step on a device in a report with an impact on the node, which has no device to act on",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts[0] = incidentv1alpha1.ReportImpact{
					Scope:         incidentv1alpha1.ScopeNode,
					ComponentKind: "node",
					ID:            "node-1",
				}
			},
			field.ErrorTypeInvalid,
			"spec.recoveryLadder[0].scope",
		),
		Entry(
			"a validation test with no name",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.ValidationTests = []string{""}
			},
			field.ErrorTypeRequired,
			"spec.validationTests[0]",
		),

		Entry(
			"a measurement that is not a JSON object",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`48`)}
			},
			field.ErrorTypeInvalid,
			"spec.measurements[xid]",
		),
		Entry(
			"a measurement with no @type",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`{"value":"48"}`)}
			},
			field.ErrorTypeRequired,
			"spec.measurements[xid].@type",
		),
		Entry(
			"seventeen validation tests with no name: only the error of the count",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.ValidationTests = make([]string, MaxTests+1)
			},
			field.ErrorTypeTooMany,
			"spec.validationTests",
		),
		Entry(
			"seventeen steps with no action: only the error of the count",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.RecoveryLadder = make([]incidentv1alpha1.RecoveryStep, MaxSteps+1)
			},
			field.ErrorTypeTooMany,
			"spec.recoveryLadder",
		),
		Entry(
			"thirty-three measurements that are not JSON objects: only the error of the count",
			func(report *incidentv1alpha1.IncidentReport) {
				for i := range MaxMeasurements + 1 {
					report.Spec.Measurements[fmt.Sprintf("m%d", i)] = runtime.RawExtension{Raw: []byte(`48`)}
				}
			},
			field.ErrorTypeTooMany,
			"spec.measurements",
		),
		Entry(
			"sixty-five impacts with no kind: only the error of the count",
			func(report *incidentv1alpha1.IncidentReport) {
				report.Spec.Impacts = make([]incidentv1alpha1.ReportImpact, MaxReportImpacts+1)
				for i := range report.Spec.Impacts {
					report.Spec.Impacts[i].Scope = incidentv1alpha1.ScopeDevice
				}
			},
			field.ErrorTypeTooMany,
			"spec.impacts",
		),
	)
})
