package convert

import (
	"path/filepath"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
	"k8s.io/apiserver/pkg/registry/rest"
	"k8s.io/utils/clock"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion"
	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/server"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/sqlite"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The JSON forms of two measurements: an Int64Value of 48, and of 79. The JSON of an int64 is a string.
const (
	xid48 = `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"48"}`
	xid79 = `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`
)

// start is the start of the incidents of the specs.
var start = time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)

// measurement returns message as a google.protobuf.Any.
func measurement(message proto.Message) *anypb.Any {
	GinkgoHelper()

	value, err := anypb.New(message)
	Expect(err).NotTo(HaveOccurred())

	return value
}

// fullIncident returns an incident with each field set: a double bit ECC error of a GPU, as a GPU health monitor
// reports it.
func fullIncident() *incidentv1.Incident {
	return &incidentv1.Incident{
		Impact: &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "GPU",
			Identifier: &incidentv1.Impact_Id{Id: "gpu-1a2b"}, Node: "node-1"},
		Agent:  "gpu-health-monitor",
		Reason: "GpuDoubleBitEccError",
		Status: incidentv1.IncidentStatus_WARNING,
		RecoveryLadder: []*incidentv1.RecoveryStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"},
			{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
		},
		Measurements:      map[string]*anypb.Any{"xid": measurement(wrapperspb.Int64(48))},
		StartTimestampUtc: timestamppb.New(start),
		ValidationTests:   []string{"dcgm-diag"},
	}
}

var _ = Describe("The conversion of an incident to the spec of an IncidentReport", func() {
	It("converts each field of the incident", func() {
		spec, err := IncidentReportSpec(fullIncident())
		Expect(err).NotTo(HaveOccurred())

		Expect(spec).To(BeComparableTo(v1alpha1.IncidentReportSpec{
			Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeDevice, ComponentKind: "GPU", ID: "gpu-1a2b",
				Node: "node-1"},
			Agent:  "gpu-health-monitor",
			Reason: "GpuDoubleBitEccError",
			Status: v1alpha1.ReportStatusWarning,
			RecoveryLadder: []v1alpha1.ReportRecoveryStep{
				{Scope: v1alpha1.ReportScopeDevice, SuggestedAction: "COMPONENT_RESET"},
				{Scope: v1alpha1.ReportScopeNode, SuggestedAction: "REBOOT"},
			},
			Measurements:    map[string]runtime.RawExtension{"xid": {Raw: []byte(xid48)}},
			StartTime:       &metav1.Time{Time: start},
			ValidationTests: []string{"dcgm-diag"},
		}))
	})

	// proto3 sends no value for 0, so an incident with no field set is a CRITICAL fault of a DEVICE.
	It("converts an incident with no field set to the zero values of the enums, and no other field", func() {
		spec, err := IncidentReportSpec(&incidentv1.Incident{})
		Expect(err).NotTo(HaveOccurred())

		Expect(spec).To(BeComparableTo(v1alpha1.IncidentReportSpec{
			Impact: v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeDevice},
			Status: v1alpha1.ReportStatusCritical,
		}))
	})

	DescribeTable("converts the identifier of the impact to its field of the oneof",
		func(impact *incidentv1.Impact, expected v1alpha1.ReportImpact) {
			spec, err := IncidentReportSpec(&incidentv1.Incident{Impact: impact})
			Expect(err).NotTo(HaveOccurred())
			Expect(spec.Impact).To(Equal(expected))
		},
		Entry("the ID of a device", &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "GPU",
			Identifier: &incidentv1.Impact_Id{Id: "gpu-1a2b"}, Node: "node-1"},
			v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeDevice, ComponentKind: "GPU", ID: "gpu-1a2b", Node: "node-1"}),
		Entry("the name of a node", &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
			Identifier: &incidentv1.Impact_Name{Name: "node-1"}, Node: "node-1"},
			v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNode, ComponentKind: "node", Name: "node-1", Node: "node-1"}),
		Entry("the label of a node group", &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE_GROUP,
			ComponentKind: "rack", Identifier: &incidentv1.Impact_Label{Label: "rack=rack-10"}},
			v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNodeGroup, ComponentKind: "rack", Label: "rack=rack-10"}),
		Entry("no identifier", &incidentv1.Impact{Scope: incidentv1.ScopeType_NONE},
			v1alpha1.ReportImpact{Scope: v1alpha1.ReportScopeNone}),
	)

	// The validation of the apiserver refuses a number that the API does not name.
	DescribeTable("keeps the name of the status in the gRPC API",
		func(status incidentv1.IncidentStatus, expected v1alpha1.ReportStatus) {
			spec, err := IncidentReportSpec(&incidentv1.Incident{Status: status})
			Expect(err).NotTo(HaveOccurred())
			Expect(spec.Status).To(Equal(expected))
		},
		Entry("CRITICAL", incidentv1.IncidentStatus_CRITICAL, v1alpha1.ReportStatusCritical),
		Entry("WARNING", incidentv1.IncidentStatus_WARNING, v1alpha1.ReportStatusWarning),
		Entry("RESOLVED", incidentv1.IncidentStatus_RESOLVED, v1alpha1.ReportStatusResolved),
		Entry("a number that the API does not name", incidentv1.IncidentStatus(7), v1alpha1.ReportStatus("7")),
	)

	// protojson adds random whitespace after some commas. The conversion removes it.
	DescribeTable("converts a measurement to the JSON form of its google.protobuf.Any, with no whitespace",
		func(message proto.Message, expected string) {
			spec, err := IncidentReportSpec(&incidentv1.Incident{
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
		Entry("a Timestamp", timestamppb.New(start),
			`{"@type":"type.googleapis.com/google.protobuf.Timestamp","value":"2026-12-17T12:00:00Z"}`),
		Entry("a Struct, with its keys in order", &structpb.Struct{Fields: map[string]*structpb.Value{
			"xid": structpb.NewNumberValue(79), "message": structpb.NewStringValue("fell off the bus")}},
			`{"@type":"type.googleapis.com/google.protobuf.Struct","value":{"message":"fell off the bus","xid":79}}`),
		Entry("a message of the program, with its fields in the object",
			&incidentv1.RecoveryStep{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
			`{"@type":"type.googleapis.com/incident.RecoveryStep","scope":"NODE","suggestedAction":"REBOOT"}`),
	)

	DescribeTable("returns an error for an incident that has no IncidentReport",
		func(change func(*incidentv1.Incident), message string) {
			incident := fullIncident()
			change(incident)

			_, err := IncidentReportSpec(incident)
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
		Entry("a start time after the year 9999", func(incident *incidentv1.Incident) {
			incident.StartTimestampUtc = &timestamppb.Timestamp{Seconds: 253402300800}
		}, "start_timestamp_utc"),
	)

	// Another writer of reports sends the report as JSON. The server of the apiserver decodes it to the internal
	// version, and its storage names it.
	It("gives the report the name that the create of the apiserver gives to it", func(ctx SpecContext) {
		spec, err := IncidentReportSpec(fullIncident())
		Expect(err).NotTo(HaveOccurred())

		hash, err := v1alpha1.Hash(&spec)
		Expect(err).NotTo(HaveOccurred())

		body, err := runtime.Encode(server.Codecs.LegacyCodec(v1alpha1.APIGroupVersion),
			&v1alpha1.IncidentReport{Spec: spec})
		Expect(err).NotTo(HaveOccurred())

		decoded, _, err := server.Codecs.UniversalDecoder(internalversion.SchemeGroupVersion).Decode(body, nil, nil)
		Expect(err).NotTo(HaveOccurred())

		storage, err := incidentreport.NewREST(server.Scheme, server.RESTOptions(incidentreport.Resource,
			sqlite.NewDecorator(filepath.Join(GinkgoT().TempDir(), "incidentreports.db"))),
			clock.RealClock{})
		Expect(err).NotTo(HaveOccurred())
		DeferCleanup(storage.Destroy)

		created, err := storage.Create(genericapirequest.WithNamespace(ctx, metav1.NamespaceNone), decoded,
			rest.ValidateAllObjectFunc, &metav1.CreateOptions{})
		Expect(err).NotTo(HaveOccurred())

		Expect(created).To(HaveField("Name", hash[:v1alpha1.NameLength]))
		Expect(created).To(HaveField("Annotations", HaveKeyWithValue(v1alpha1.HashAnnotation, hash)))
	})

	// Step 5 of the README shows these names. The incidents are the incidents of its demo, with the agent and the
	// impact of a node fault that the health check client sets. When a spec of this table fails, update the README.
	DescribeTable("gives the reports of the demo of the README the names that the README shows",
		func(impact *incidentv1.Impact, reason string, status incidentv1.IncidentStatus,
			ladder []*incidentv1.RecoveryStep, name string) {
			spec, err := IncidentReportSpec(&incidentv1.Incident{Impact: impact, Agent: "health-check-client",
				Reason: reason, Status: status, RecoveryLadder: ladder})
			Expect(err).NotTo(HaveOccurred())

			hash, err := v1alpha1.Hash(&spec)
			Expect(err).NotTo(HaveOccurred())
			Expect(hash[:v1alpha1.NameLength]).To(Equal(name))
		},
		Entry("the failure of the node", demoNode, "DeviceFellOffBus", incidentv1.IncidentStatus_CRITICAL,
			[]*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}}, "26928c4"),
		Entry("the end of the failure of the node", demoNode, "DeviceFellOffBus",
			incidentv1.IncidentStatus_RESOLVED, nil, "9548a1e"),
		Entry("the failure of the GPU", demoGPU, "GpuDoubleBitEccError", incidentv1.IncidentStatus_CRITICAL,
			[]*incidentv1.RecoveryStep{{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"}},
			"eb38c58"),
		Entry("the end of the failure of the GPU", demoGPU, "GpuDoubleBitEccError",
			incidentv1.IncidentStatus_RESOLVED, nil, "9eda296"),
	)
})

// The impacts of the demo of the README: the fault of a node, and the fault of the GPU that the README shows.
var (
	demoNode = &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: "node",
		Identifier: &incidentv1.Impact_Name{Name: "accelerator-health-worker"}, Node: "accelerator-health-worker"}
	demoGPU = &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "GPU",
		Identifier: &incidentv1.Impact_Id{Id: "gpu-04bf42ba-2fb4-6e4b-0211-29fef69f8b71"},
		Node:       "accelerator-health-worker2"}
)
