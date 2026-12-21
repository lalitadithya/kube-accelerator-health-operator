package convert

import (
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The JSON forms of two Int64Value measurements: the JSON of an int64 is a string.
const (
	// xid48 is the JSON form of an Int64Value of 48.
	xid48 = `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"48"}`
	// xid79 is the JSON form of an Int64Value of 79.
	xid79 = `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`
)

// The node and the agent of the calls of the specs, as the authorization of a call gives them.
const (
	// callNode is the node of the calls.
	callNode = "node-1"
	// callAgent is the agent of the calls: the username of the service account of a GPU health monitor.
	callAgent = "system:serviceaccount:monitors:gpu-health-monitor"
)

// measuredAt is the time of the Timestamp measurement of the specs.
var measuredAt = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

// measurement returns message as a google.protobuf.Any.
func measurement(message proto.Message) *anypb.Any {
	GinkgoHelper()

	value, err := anypb.New(message)
	Expect(err).NotTo(HaveOccurred())

	return value
}

// fullIncident returns an incident with each field set: a double bit ECC error of a GPU and of its node.
func fullIncident() *incidentv1.Incident {
	return &incidentv1.Incident{
		Reason: "GpuDoubleBitEccError",
		Impact: []*incidentv1.Impact{
			{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
				Identifier: &incidentv1.Impact_Id{Id: "gpu-1a2b"}},
			{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
				Identifier: &incidentv1.Impact_Name{Name: callNode}},
		},
		Status: incidentv1.IncidentStatus_WARNING,
		RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
		Measurements:    map[string]*anypb.Any{"xid": measurement(wrapperspb.Int64(48))},
		ValidationTests: []string{"dcgm-diag"},
		DryRun:          true,
	}
}

var _ = Describe("The conversion of an incident to the spec of an IncidentReport", func() {
	It("converts each field of the incident, and takes the node and the agent from the call", func() {
		spec, err := IncidentReportSpec(callNode, callAgent, fullIncident())
		Expect(err).NotTo(HaveOccurred())

		Expect(spec).To(BeComparableTo(v1alpha1.IncidentReportSpec{
			Node:   callNode,
			Agent:  callAgent,
			Reason: "GpuDoubleBitEccError",
			Status: v1alpha1.ReportStatusWarning,
			Impacts: []v1alpha1.ReportImpact{
				{Scope: v1alpha1.ScopeDevice, ComponentKind: "gpu", ID: "gpu-1a2b"},
				{Scope: v1alpha1.ScopeNode, ComponentKind: "node", Name: callNode},
			},
			DryRun: true,
			RecoveryLadder: []v1alpha1.RecoveryStep{
				{Scope: v1alpha1.ScopeDevice, Action: "COMPONENT_RESET"},
				{Scope: v1alpha1.ScopeNode, Action: "REBOOT"},
			},
			Measurements:    map[string]runtime.RawExtension{"xid": {Raw: []byte(xid48)}},
			ValidationTests: []string{"dcgm-diag"},
		}))
	})

	It("converts an incident with no field set to the unknown status, and no other field of the incident",
		func() {
			spec, err := IncidentReportSpec(callNode, callAgent, &incidentv1.Incident{})
			Expect(err).NotTo(HaveOccurred())

			Expect(spec).To(BeComparableTo(v1alpha1.IncidentReportSpec{Node: callNode, Agent: callAgent,
				Status: v1alpha1.ReportStatus("INCIDENT_STATUS_UNKNOWN")}))
		})

	DescribeTable("converts the identifier of an impact to its field of the oneof",
		func(impact *incidentv1.Impact, expected v1alpha1.ReportImpact) {
			spec, err := IncidentReportSpec(callNode, callAgent, &incidentv1.Incident{
				Impact: []*incidentv1.Impact{impact}})
			Expect(err).NotTo(HaveOccurred())
			Expect(spec.Impacts).To(HaveExactElements(expected))
		},
		Entry("the ID of a device", &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
			Identifier: &incidentv1.Impact_Id{Id: "gpu-1a2b"}},
			v1alpha1.ReportImpact{Scope: v1alpha1.ScopeDevice, ComponentKind: "gpu", ID: "gpu-1a2b"}),
		Entry("the name of a node", &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
			Identifier: &incidentv1.Impact_Name{Name: callNode}},
			v1alpha1.ReportImpact{Scope: v1alpha1.ScopeNode, ComponentKind: "node", Name: callNode}),
		Entry("the label of a node group", &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE_GROUP,
			ComponentKind: "rack", Identifier: &incidentv1.Impact_Label{Label: "rack=rack-10"}},
			v1alpha1.ReportImpact{Scope: v1alpha1.ScopeNodeGroup, ComponentKind: "rack", Label: "rack=rack-10"}),
		Entry("no identifier, and the unknown scope", &incidentv1.Impact{},
			v1alpha1.ReportImpact{Scope: v1alpha1.ScopeType("SCOPE_TYPE_UNKNOWN")}),
	)

	DescribeTable("gives the entity of an impact: the node of the call, or the device by its kind and its identifier",
		func(impact *incidentv1.Impact, expected v1alpha1.EntitySelector) {
			Expect(Entity(callNode, impact)).To(Equal(expected))
		},
		Entry("a device by its ID", &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
			Identifier: &incidentv1.Impact_Id{Id: "gpu-1a2b"}},
			v1alpha1.EntitySelector{Kind: "gpu", Match: "gpu-1a2b"}),
		Entry("a device by its name", &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "nic",
			Identifier: &incidentv1.Impact_Name{Name: "mlx5_0"}},
			v1alpha1.EntitySelector{Kind: "nic", Match: "mlx5_0"}),
		Entry("the node, as the node of the call", &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE,
			ComponentKind: incidentv1.ComponentKindNode, Identifier: &incidentv1.Impact_Name{Name: callNode}},
			v1alpha1.EntitySelector{Kind: v1alpha1.EntityKindNode, Match: callNode}),
	)

	DescribeTable("keeps the name of the status in the gRPC API",
		func(status incidentv1.IncidentStatus, expected v1alpha1.ReportStatus) {
			spec, err := IncidentReportSpec(callNode, callAgent, &incidentv1.Incident{Status: status})
			Expect(err).NotTo(HaveOccurred())
			Expect(spec.Status).To(Equal(expected))
		},
		Entry("CRITICAL", incidentv1.IncidentStatus_CRITICAL, v1alpha1.ReportStatusCritical),
		Entry("WARNING", incidentv1.IncidentStatus_WARNING, v1alpha1.ReportStatusWarning),
		Entry("RESOLVED", incidentv1.IncidentStatus_RESOLVED, v1alpha1.ReportStatusResolved),
		Entry("INFO", incidentv1.IncidentStatus_INFO, v1alpha1.ReportStatusInfo),
		Entry("a number that the API does not name", incidentv1.IncidentStatus(7), v1alpha1.ReportStatus("7")),
	)

	DescribeTable("converts a measurement to the JSON form of its google.protobuf.Any, with no whitespace",
		func(message proto.Message, expected string) {
			spec, err := IncidentReportSpec(callNode, callAgent, &incidentv1.Incident{
				Measurements: map[string]*anypb.Any{"value": measurement(message)}})
			Expect(err).NotTo(HaveOccurred())
			Expect(string(spec.Measurements["value"].Raw)).To(Equal(expected))
		},
		Entry("an Int64Value", wrapperspb.Int64(79), xid79),
		Entry("a UInt32Value", wrapperspb.UInt32(79),
			`{"@type":"type.googleapis.com/google.protobuf.UInt32Value","value":79}`),
		Entry("a DoubleValue", wrapperspb.Double(87.5),
			`{"@type":"type.googleapis.com/google.protobuf.DoubleValue","value":87.5}`),
		Entry("a BoolValue", wrapperspb.Bool(true),
			`{"@type":"type.googleapis.com/google.protobuf.BoolValue","value":true}`),
		Entry("a StringValue", wrapperspb.String("Double Bit ECC"),
			`{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"Double Bit ECC"}`),
		Entry("a Duration", durationpb.New(90*time.Second),
			`{"@type":"type.googleapis.com/google.protobuf.Duration","value":"90s"}`),
		Entry("a Timestamp", timestamppb.New(measuredAt),
			`{"@type":"type.googleapis.com/google.protobuf.Timestamp","value":"2026-12-17T12:00:00Z"}`),
		Entry("a Struct, with its keys in order", &structpb.Struct{Fields: map[string]*structpb.Value{
			"xid": structpb.NewNumberValue(79), "message": structpb.NewStringValue("fell off the bus")}},
			`{"@type":"type.googleapis.com/google.protobuf.Struct","value":{"message":"fell off the bus","xid":79}}`),
		Entry("a message of the program, with its fields in the object",
			&incidentv1.RemediationStep{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
			`{"@type":"type.googleapis.com/incident.RemediationStep","scope":"NODE","suggestedAction":"REBOOT"}`),
	)

	DescribeTable("returns an error for an incident that has no IncidentReport",
		func(change func(*incidentv1.Incident), message string) {
			incident := fullIncident()
			change(incident)

			_, err := IncidentReportSpec(callNode, callAgent, incident)
			Expect(err).To(MatchError(ContainSubstring(message)))
		},
		Entry("a measurement of a type that the program does not know", func(incident *incidentv1.Incident) {
			incident.Measurements["temperature"] = &anypb.Any{TypeUrl: "type.googleapis.com/example.GpuTemperature",
				Value: []byte{0x08, 0x57}}
		}, `measurement "temperature"`),
		Entry("a measurement with data that is not its type", func(incident *incidentv1.Incident) {
			incident.Measurements["xid"] = &anypb.Any{TypeUrl: "type.googleapis.com/google.protobuf.Int64Value",
				Value: []byte{0xff}}
		}, `measurement "xid"`),
	)

	It("gives the report a UUID name that the apiserver accepts after the JSON of a request", func() {
		report, err := IncidentReport(callNode, callAgent, fullIncident())
		Expect(err).NotTo(HaveOccurred())
		Expect(report.Name).To(MatchRegexp(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`))
		Expect(report.Annotations).To(BeEmpty())

		body, err := runtime.Encode(server.Codecs.LegacyCodec(v1alpha1.APIGroupVersion), report)
		Expect(err).NotTo(HaveOccurred())

		decoded, _, err := server.Codecs.UniversalDecoder(internalversion.SchemeGroupVersion).Decode(body, nil, nil)
		Expect(err).NotTo(HaveOccurred())

		received, ok := decoded.(*v1alpha1.IncidentReport)
		Expect(ok).To(BeTrue())
		Expect(received.Name).To(Equal(report.Name))
		Expect(validation.ValidateIncidentReport(received)).To(BeEmpty())
	})

	It("gives each report of the same incident a new name", func() {
		first, err := IncidentReport(callNode, callAgent, fullIncident())
		Expect(err).NotTo(HaveOccurred())

		second, err := IncidentReport(callNode, callAgent, fullIncident())
		Expect(err).NotTo(HaveOccurred())

		Expect(second.Spec).To(Equal(first.Spec))
		Expect(second.Name).NotTo(Equal(first.Name))
	})

	DescribeTable("gives no report for a call that the validation of the apiserver refuses",
		func(node, agent, field string) {
			_, err := IncidentReport(node, agent, fullIncident())
			Expect(err).To(MatchError(ContainSubstring(field)))
		},
		Entry("an agent longer than the limit of a field manager", callNode,
			strings.Repeat("a", validation.MaxAgentLength+1), "spec.agent"),
		Entry("no agent", callNode, "", "spec.agent"),
		Entry("no node", "", callAgent, "spec.node"),
		Entry("a node that is not the name of a Node", "Node_1", callAgent, "spec.node"),
	)
})
