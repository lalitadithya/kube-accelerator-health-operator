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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// reportName is the name of the reports of the specs: a UUID in lowercase.
const reportName = "3f6c2a9e-8b1d-4e7f-a052-9c4d1e6b7a38"

// measurement returns a measurement with an Int64Value.
func measurement(value int) runtime.RawExtension {
	return runtime.RawExtension{
		Raw: fmt.Appendf(nil, `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"%d"}`, value)}
}

// validReport returns a valid report with each field set: a double bit ECC error of a GPU.
func validReport() *v1alpha1.IncidentReport {
	return &v1alpha1.IncidentReport{
		ObjectMeta: metav1.ObjectMeta{Name: reportName},
		Spec: v1alpha1.IncidentReportSpec{
			Node:    "node-1",
			Agent:   "system:serviceaccount:monitors:gpu-health-monitor",
			Reason:  "GpuDoubleBitEccError",
			Status:  v1alpha1.ReportStatusCritical,
			Impacts: []v1alpha1.ReportImpact{{Scope: v1alpha1.ScopeDevice, ComponentKind: "gpu", ID: "gpu-1a2b"}},
			RecoveryLadder: []v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"}},
			Measurements:    map[string]runtime.RawExtension{"xid": measurement(48)},
			ValidationTests: []string{"dcgm-diag"},
		},
	}
}

// long returns a string of n bytes.
func long(n int) string {
	return strings.Repeat("a", n)
}

var _ = Describe("The checks of a new IncidentReport", func() {
	It("accept a report with each field set", func() {
		Expect(ValidateIncidentReport(validReport())).To(BeEmpty())
	})

	It("accept the status INFO and the dry-run flag", func() {
		report := validReport()
		report.Spec.Status = v1alpha1.ReportStatusInfo
		report.Spec.DryRun = true

		Expect(ValidateIncidentReport(report)).To(BeEmpty())
	})

	It("accept a report with only the node, the agent, the reason and the status", func() {
		report := &v1alpha1.IncidentReport{ObjectMeta: metav1.ObjectMeta{Name: reportName},
			Spec: v1alpha1.IncidentReportSpec{
				Node:   "node-1",
				Agent:  "system:serviceaccount:monitors:health-check",
				Reason: "DeviceFellOffBus",
				Status: v1alpha1.ReportStatusResolved,
			}}

		Expect(ValidateIncidentReport(report)).To(BeEmpty())
	})

	It("accept each string, list and map at its limit", func() {
		report := validReport()
		report.Spec.Node = strings.Repeat("a.", MaxNameLength/2) + "a"
		report.Spec.Agent = long(MaxAgentLength)
		report.Spec.Reason = "A" + long(MaxReasonLength-1)
		report.Spec.Impacts = slices.Repeat([]v1alpha1.ReportImpact{{Scope: v1alpha1.ScopeNodeGroup,
			ComponentKind: strings.Repeat("z", MaxTokenLength), Label: long(MaxLabelLength)}}, MaxReportImpacts)
		report.Spec.RecoveryLadder = slices.Repeat([]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
			Action: long(MaxTokenLength)}}, MaxSteps)
		report.Spec.ValidationTests = slices.Repeat([]string{long(MaxNameLength)}, MaxTests)
		report.Spec.Measurements = map[string]runtime.RawExtension{}

		for i := range MaxMeasurements - 1 {
			report.Spec.Measurements[fmt.Sprint(i)] = measurement(i)
		}

		prefix := `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"`
		report.Spec.Measurements[long(MaxTokenLength)] = runtime.RawExtension{
			Raw: []byte(prefix + long(MaxMeasurementBytes-len(prefix)-2) + `"}`)}

		Expect(report.Spec.Node).To(HaveLen(MaxNameLength))
		Expect(report.Spec.Measurements[long(MaxTokenLength)].Raw).To(HaveLen(MaxMeasurementBytes))
		Expect(ValidateIncidentReport(report)).To(BeEmpty())
	})

	DescribeTable("refuse a name that is not a UUID in lowercase",
		func(name string) {
			report := validReport()
			report.Name = name

			Expect(ValidateIncidentReport(report)).To(ConsistOf(And(
				HaveField("Type", field.ErrorTypeInvalid),
				HaveField("Field", "metadata.name"),
				HaveField("Detail", ContainSubstring("must be a UUID in lowercase")))))
		},
		Entry("no name", ""),
		Entry("a name of a Kubernetes object", "report-1"),
		Entry("the 12 characters of an earlier name", "98cdf3073ed8"),
		Entry("a UUID in uppercase", strings.ToUpper(reportName)),
		Entry("a UUID with no hyphens", strings.ReplaceAll(reportName, "-", "")),
		Entry("a UUID in braces", "{"+reportName+"}"),
		Entry("a UUID with more characters", reportName+"0"),
	)

	DescribeTable("refuse a report with one error",
		func(change func(*v1alpha1.IncidentReport), errorType field.ErrorType, path string) {
			report := validReport()
			change(report)

			Expect(ValidateIncidentReport(report)).To(ConsistOf(And(HaveField("Type", errorType),
				HaveField("Field", path))))
		},
		Entry("a generateName: the apiserver sets the name", func(r *v1alpha1.IncidentReport) {
			r.GenerateName = "report-"
		}, field.ErrorTypeForbidden, "metadata.generateName"),
		Entry("a resourceVersion: the apiserver sets it", func(r *v1alpha1.IncidentReport) {
			r.ResourceVersion = "5"
		}, field.ErrorTypeForbidden, "metadata.resourceVersion"),

		Entry("no node", func(r *v1alpha1.IncidentReport) { r.Spec.Node = "" },
			field.ErrorTypeRequired, "spec.node"),
		Entry("a node that is not a node name", func(r *v1alpha1.IncidentReport) { r.Spec.Node = "Node_1" },
			field.ErrorTypeInvalid, "spec.node"),
		Entry("no agent", func(r *v1alpha1.IncidentReport) { r.Spec.Agent = "" },
			field.ErrorTypeRequired, "spec.agent"),
		Entry("no reason", func(r *v1alpha1.IncidentReport) { r.Spec.Reason = "" },
			field.ErrorTypeRequired, "spec.reason"),
		Entry("a reason that is not PascalCase", func(r *v1alpha1.IncidentReport) {
			r.Spec.Reason = "gpuDoubleBitEccError"
		}, field.ErrorTypeInvalid, "spec.reason"),
		Entry("a reason with a character that is not a letter or a digit", func(r *v1alpha1.IncidentReport) {
			r.Spec.Reason = "Gpu-Xid-Error"
		}, field.ErrorTypeInvalid, "spec.reason"),
		Entry("no status", func(r *v1alpha1.IncidentReport) { r.Spec.Status = "" },
			field.ErrorTypeRequired, "spec.status"),
		Entry("a status that the gRPC API does not have", func(r *v1alpha1.IncidentReport) {
			r.Spec.Status = "Critical"
		}, field.ErrorTypeNotSupported, "spec.status"),
		Entry("no scope of an impact", func(r *v1alpha1.IncidentReport) { r.Spec.Impacts[0].Scope = "" },
			field.ErrorTypeRequired, "spec.impacts[0].scope"),
		Entry("no component kind of an impact", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ComponentKind = ""
		}, field.ErrorTypeRequired, "spec.impacts[0].componentKind"),
		Entry("a component kind in upper case", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ComponentKind = "GPU"
		}, field.ErrorTypeInvalid, "spec.impacts[0].componentKind"),
		Entry("a component kind with a slash", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ComponentKind = "gpu/nvidia"
		}, field.ErrorTypeInvalid, "spec.impacts[0].componentKind"),
		Entry("a scope of an impact that the gRPC API does not have", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].Scope = "RACK"
		}, field.ErrorTypeNotSupported, "spec.impacts[0].scope"),

		Entry("an ID and a name of an entity", func(r *v1alpha1.IncidentReport) { r.Spec.Impacts[0].Name = "gpu-0" },
			field.ErrorTypeForbidden, "spec.impacts[0].name"),
		Entry("an ID and a label of an entity", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].Label = "rack=1"
		}, field.ErrorTypeForbidden, "spec.impacts[0].label"),
		Entry("a name and a label of an entity", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ID, r.Spec.Impacts[0].Name, r.Spec.Impacts[0].Label = "", "node-1", "rack=1"
		}, field.ErrorTypeForbidden, "spec.impacts[0].label"),

		Entry("a step with no scope", func(r *v1alpha1.IncidentReport) { r.Spec.RecoveryLadder[1].Scope = "" },
			field.ErrorTypeRequired, "spec.recoveryLadder[1].scope"),
		Entry("a step with a scope that the gRPC API does not have", func(r *v1alpha1.IncidentReport) {
			r.Spec.RecoveryLadder[1].Scope = "CLUSTER"
		}, field.ErrorTypeNotSupported, "spec.recoveryLadder[1].scope"),
		Entry("a step with no action", func(r *v1alpha1.IncidentReport) {
			r.Spec.RecoveryLadder[0].Action = ""
		}, field.ErrorTypeRequired, "spec.recoveryLadder[0].action"),
		Entry("a validation test with no name", func(r *v1alpha1.IncidentReport) {
			r.Spec.ValidationTests = []string{""}
		}, field.ErrorTypeRequired, "spec.validationTests[0]"),

		Entry("a measurement that is not a JSON object", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`48`)}
		}, field.ErrorTypeInvalid, "spec.measurements[xid]"),
		Entry("a measurement that is null", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements["xid"] = runtime.RawExtension{}
		}, field.ErrorTypeInvalid, "spec.measurements[xid]"),
		Entry("a measurement with no @type", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`{"value":"48"}`)}
		}, field.ErrorTypeRequired, "spec.measurements[xid].@type"),
		Entry("a measurement with a @type that is not a string", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements["xid"] = runtime.RawExtension{Raw: []byte(`{"@type":5,"value":"48"}`)}
		}, field.ErrorTypeRequired, "spec.measurements[xid].@type"),
		Entry("a measurement with an empty key", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements[""] = measurement(1)
		}, field.ErrorTypeInvalid, "spec.measurements"),

		Entry("a node that is too long", func(r *v1alpha1.IncidentReport) { r.Spec.Node = long(MaxNameLength + 1) },
			field.ErrorTypeInvalid, "spec.node"),
		Entry("an agent that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Agent = long(MaxAgentLength + 1)
		}, field.ErrorTypeTooLong, "spec.agent"),
		Entry("a reason that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Reason = "A" + long(MaxReasonLength)
		}, field.ErrorTypeTooLong, "spec.reason"),
		Entry("a component kind that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ComponentKind = strings.Repeat("z", MaxTokenLength+1)
		}, field.ErrorTypeTooLong, "spec.impacts[0].componentKind"),
		Entry("an ID that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ID = long(MaxNameLength + 1)
		}, field.ErrorTypeTooLong, "spec.impacts[0].id"),
		Entry("a name that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ID, r.Spec.Impacts[0].Name = "", long(MaxNameLength+1)
		}, field.ErrorTypeTooLong, "spec.impacts[0].name"),
		Entry("a label that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts[0].ID, r.Spec.Impacts[0].Label = "", long(MaxLabelLength+1)
		}, field.ErrorTypeTooLong, "spec.impacts[0].label"),
		Entry("an action that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.RecoveryLadder[0].Action = long(MaxTokenLength + 1)
		}, field.ErrorTypeTooLong, "spec.recoveryLadder[0].action"),
		Entry("a test name that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.ValidationTests = []string{long(MaxNameLength + 1)}
		}, field.ErrorTypeTooLong, "spec.validationTests[0]"),
		Entry("a key of a measurement that is too long", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements[long(MaxTokenLength+1)] = measurement(1)
		}, field.ErrorTypeInvalid, "spec.measurements"),
		Entry("a measurement that is too large", func(r *v1alpha1.IncidentReport) {
			r.Spec.Measurements["message"] = runtime.RawExtension{
				Raw: []byte(`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"` +
					long(MaxMeasurementBytes) + `"}`)}
		}, field.ErrorTypeTooLong, "spec.measurements[message]"),

		Entry("too many impacts", func(r *v1alpha1.IncidentReport) {
			r.Spec.Impacts = slices.Repeat(r.Spec.Impacts, MaxReportImpacts+1)
		}, field.ErrorTypeTooMany, "spec.impacts"),
		Entry("too many steps", func(r *v1alpha1.IncidentReport) {
			r.Spec.RecoveryLadder = slices.Repeat([]v1alpha1.RecoveryStep{{Scope: v1alpha1.ScopeNode,
				Action: "REBOOT"}}, MaxSteps+1)
		}, field.ErrorTypeTooMany, "spec.recoveryLadder"),
		Entry("too many validation tests", func(r *v1alpha1.IncidentReport) {
			r.Spec.ValidationTests = slices.Repeat([]string{"dcgm-diag"}, MaxTests+1)
		}, field.ErrorTypeTooMany, "spec.validationTests"),
		Entry("too many measurements", func(r *v1alpha1.IncidentReport) {
			for i := range MaxMeasurements {
				r.Spec.Measurements[fmt.Sprint(i)] = measurement(i)
			}
		}, field.ErrorTypeTooMany, "spec.measurements"),
	)
})
