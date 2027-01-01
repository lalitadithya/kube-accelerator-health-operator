package service

import (
	"context"
	"encoding/json"
	"reflect"
	"sync/atomic"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"google.golang.org/protobuf/types/known/wrapperspb"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/convert"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// reportCreates gives a client of the API server whose creates of IncidentReports wait, and counts them.
type reportCreates struct {
	// delay is the wait of each create of an IncidentReport.
	delay time.Duration
	// waiting counts the creates of IncidentReports that wait now.
	waiting atomic.Int32
	// most is the most creates of IncidentReports that waited at one time.
	most atomic.Int32
}

// client returns a client of the API server that waits delay before each create of an IncidentReport.
func (r *reportCreates) client() client.WithWatch {
	return interceptor.NewClient(env.Client, interceptor.Funcs{
		Create: func(ctx context.Context, apiClient client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isReport := obj.(*incidentv1alpha1.IncidentReport); isReport {
				if err := r.wait(ctx); err != nil {
					return err
				}
			}

			return apiClient.Create(ctx, obj, opts...)
		},
	})
}

// wait waits delay, or until ctx ends, and counts the most creates that wait at one time.
func (r *reportCreates) wait(ctx context.Context) error {
	waiting := r.waiting.Add(1)
	defer r.waiting.Add(-1)

	for most := r.most.Load(); waiting > most && !r.most.CompareAndSwap(most, waiting); most = r.most.Load() {
	}

	select {
	case <-time.After(r.delay):
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// uuidV7Name matches the name that the service gives to a report: a UUIDv7 in lowercase, which sorts by time.
const uuidV7Name = `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`

// reportOf returns the IncidentReport of an incident of the agent for the node, as the service creates it.
func reportOf(nodeName string, incident *incidentv1.Incident) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	want, err := convert.IncidentReport(nodeName, agent, incident)
	Expect(err).NotTo(HaveOccurred())

	return want
}

// specJSON returns the JSON value of a spec, which a comparison reads with no order of the keys.
func specJSON(spec incidentv1alpha1.IncidentReportSpec) any {
	GinkgoHelper()

	data, err := json.Marshal(spec)
	Expect(err).NotTo(HaveOccurred())

	var value any
	Expect(json.Unmarshal(data, &value)).To(Succeed())

	return value
}

// reportsOf returns the IncidentReports of the API server with the spec of the incident of the agent for the node.
func reportsOf(ctx context.Context, nodeName string, incident *incidentv1.Incident) []incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	want := specJSON(reportOf(nodeName, incident).Spec)
	list := &incidentv1alpha1.IncidentReportList{}
	Expect(env.Client.List(ctx, list)).To(Succeed())

	var reports []incidentv1alpha1.IncidentReport

	for _, report := range list.Items {
		if reflect.DeepEqual(specJSON(report.Spec), want) {
			reports = append(reports, report)
		}
	}

	return reports
}

// expectReport returns a report of the incident of the agent for the node, and checks its name and field manager.
func expectReport(
	ctx context.Context,
	nodeName string,
	incident *incidentv1.Incident,
) *incidentv1alpha1.IncidentReport {
	GinkgoHelper()

	reports := reportsOf(ctx, nodeName, incident)
	Expect(reports).NotTo(BeEmpty(), "the reports of %s", incident.GetReason())

	for _, report := range reports {
		Expect(report.Name).To(MatchRegexp(uuidV7Name))
		Expect(report.ManagedFields).To(ContainElement(HaveField("Manager", sharedtypes.IncidentService)))
	}

	return &reports[0]
}

// anyOf returns the message as a google.protobuf.Any: the form of a measurement.
func anyOf(message proto.Message) *anypb.Any {
	GinkgoHelper()

	value, err := anypb.New(message)
	Expect(err).NotTo(HaveOccurred())

	return value
}

var _ = Describe("The history of the incident service", func() {
	It("creates the report of an incident with each field as the call sends it, and with the node and the agent of "+
		"the call",
		func(ctx SpecContext) {
			name := uniqueName("fields")
			measurements := map[string]struct {
				value proto.Message
				json  string
			}{
				"xid": {
					value: wrapperspb.Int64(79),
					json:  `{"@type":"type.googleapis.com/google.protobuf.Int64Value","value":"79"}`,
				},
				"count": {
					value: wrapperspb.UInt32(79),
					json:  `{"@type":"type.googleapis.com/google.protobuf.UInt32Value","value":79}`,
				},
				"temperature": {
					value: wrapperspb.Double(87.5),
					json:  `{"@type":"type.googleapis.com/google.protobuf.DoubleValue","value":87.5}`,
				},
				"throttled": {
					value: wrapperspb.Bool(true),
					json:  `{"@type":"type.googleapis.com/google.protobuf.BoolValue","value":true}`,
				},
				"message": {
					value: wrapperspb.String("Double Bit ECC"),
					json:  `{"@type":"type.googleapis.com/google.protobuf.StringValue","value":"Double Bit ECC"}`,
				},
				"window": {
					value: durationpb.New(90 * time.Second),
					json:  `{"@type":"type.googleapis.com/google.protobuf.Duration","value":"90s"}`,
				},
				"measuredAt": {
					value: timestamppb.New(time.Date(2026, time.December, 17, 12, 0, 0, 0, time.UTC)),
					json:  `{"@type":"type.googleapis.com/google.protobuf.Timestamp","value":"2026-12-17T12:00:00Z"}`,
				},
				"details": {
					value: &structpb.Struct{
						Fields: map[string]*structpb.Value{
							"xid":     structpb.NewNumberValue(79),
							"message": structpb.NewStringValue("off the bus"),
						},
					},
					json: `{"@type":"type.googleapis.com/google.protobuf.Struct","value":{"message":"off the bus","xid":79}}`,
				},
				"step": {
					value: &incidentv1.RemediationStep{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
					json:  `{"@type":"type.googleapis.com/incident.RemediationStep","scope":"NODE","suggestedAction":"REBOOT"}`,
				},
			}

			incident := &incidentv1.Incident{
				Reason: "GpuDoubleBitEccError",
				Status: incidentv1.IncidentStatus_WARNING,
				Impact: []*incidentv1.Impact{deviceImpact("GPU-0"), nodeImpact(name)},
				RemediationLadder: []*incidentv1.RemediationStep{
					{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"},
					{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REPLACE_VM"},
				},
				Measurements:    map[string]*anypb.Any{},
				ValidationTests: []string{"dcgm-diag"},
				DryRun:          true,
			}
			for key, measurement := range measurements {
				incident.Measurements[key] = anyOf(measurement.value)
			}

			Expect(report(ctx, newService(true), name, incident)).To(Succeed())

			list := &incidentv1alpha1.IncidentReportList{}
			Expect(env.Client.List(ctx, list)).To(Succeed())

			var stored incidentv1alpha1.IncidentReport
			Expect(list.Items).To(ContainElement(HaveField("Spec.Node", name), &stored))
			Expect(stored.Name).To(MatchRegexp(uuidV7Name))
			Expect(stored.Spec.Measurements).To(HaveLen(len(measurements)))

			for key, measurement := range measurements {
				Expect(stored.Spec.Measurements).To(HaveKeyWithValue(key, HaveField("Raw", MatchJSON(measurement.json))))
			}

			stored.Spec.Measurements = nil
			Expect(stored.Spec).To(Equal(incidentv1alpha1.IncidentReportSpec{
				Node:   name,
				Agent:  agent,
				Reason: "GpuDoubleBitEccError",
				Status: incidentv1alpha1.ReportStatusWarning,
				Impacts: []incidentv1alpha1.ReportImpact{
					{
						Scope:         incidentv1alpha1.ScopeDevice,
						ComponentKind: "gpu",
						ID:            "GPU-0",
					},
					{
						Scope:         incidentv1alpha1.ScopeNode,
						ComponentKind: incidentv1.ComponentKindNode,
						Name:          name,
					},
				},
				DryRun: true,
				RecoveryLadder: []incidentv1alpha1.RecoveryStep{
					{Scope: incidentv1alpha1.ScopeNode, Action: "REBOOT"},
					{Scope: incidentv1alpha1.ScopeNode, Action: "REPLACE_VM"},
				},
				ValidationTests: []string{"dcgm-diag"},
			}))
		})

	It("creates the report of a call that changes no Incident, and a new report for each resend",
		func(ctx SpecContext) {
			name := uniqueName("resend")
			createNode(ctx, name)
			cleanupIncident(name)

			incident := failure(name, "DeviceFellOffBus")
			Expect(report(ctx, newService(false), name, incident)).To(Succeed())

			Expect(report(ctx, newService(true), name, incident)).To(Succeed())
			first := expectReport(ctx, name, incident)
			Expect(reportsOf(ctx, name, incident)).To(HaveLen(1))

			Expect(report(ctx, newService(true), name, incident)).To(Succeed())
			Expect(reportsOf(ctx, name, incident)).To(ConsistOf(
				HaveField("Name", first.Name),
				HaveField("Name", Not(Equal(first.Name))),
			))
		})

	It("creates the report of each incident of a call whose write fails before the write of an Incident, and then "+
		"replies Unavailable",
		func(ctx SpecContext) {
			missing := uniqueName("missing")
			cleanupIncident(missing)

			gone := failure(missing, "DeviceFellOffBus")
			ecc := failure(missing, "GpuDoubleBitEccError")
			Expect(report(ctx, newService(true), missing, gone, ecc)).To(beStatus(codes.Unavailable, sharederrors.ErrNoNode.Error()))

			expectNoIncident(ctx, missing)
			expectReport(ctx, missing, gone)
			expectReport(ctx, missing, ecc)
		})

	It("creates the reports of a call at the same time", func(ctx SpecContext) {
		name := uniqueName("together")
		createNode(ctx, name)
		cleanupIncident(name)

		incidents := []*incidentv1.Incident{
			failure(name, "DeviceFellOffBus"),
			failure(name, "GpuDoubleBitEccError"),
			failure(name, "GpuXidError"),
		}
		creates := &reportCreates{delay: 500 * time.Millisecond}

		Expect(report(ctx, serviceOf(creates.client(), env.Config, env.Client, true, nil), name, incidents...)).To(Succeed())

		Expect(creates.most.Load()).To(BeEquivalentTo(len(incidents)), "the creates of the reports that wait at one time")

		for _, incident := range incidents {
			expectReport(ctx, name, incident)
		}
	})

	It("waits 1 second at most for the history after the write of the Incident, and stops a report that is left",
		func(ctx SpecContext) {
			name := uniqueName("bounded-history")
			createNode(ctx, name)
			cleanupIncident(name)

			creates := &reportCreates{delay: 30 * time.Second}
			incidentService := serviceOf(creates.client(), env.Config, env.Client, true, nil)
			incidentService.historyWait = defaultHistoryWait
			incident := failure(name, "DeviceFellOffBus")
			start := time.Now()

			Expect(report(ctx, incidentService, name, incident)).To(Succeed())

			Expect(time.Since(start)).To(BeNumerically("<", 15*time.Second), "the call does not wait for a late report")
			Expect(incidentReasonsOf(getIncident(ctx, name))).To(ConsistOf("DeviceFellOffBus"))
			Expect(reportsOf(ctx, name, incident)).To(BeEmpty())
		})
})
