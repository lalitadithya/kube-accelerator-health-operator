package grpcvalidation

import (
	"context"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
	"k8s.io/component-base/metrics/testutil"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// The node and the agent of the calls of the specs.
const (
	// node is the node of each call.
	node = "node-1"
	// agent is the agent of each call: the username of the service account of a health check.
	agent = "system:serviceaccount:monitors:health-check"
)

// reportMethod is the method that the interceptor of the specs checks.
var reportMethod = incidentv1.IncidentServiceV1_Report_FullMethodName

// nodeImpact returns the impact of the node of the calls: the scope NODE, and the component kind node.
func nodeImpact() *incidentv1.Impact {
	return &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE, ComponentKind: incidentv1.ComponentKindNode,
		Identifier: &incidentv1.Impact_Name{Name: node}}
}

// deviceImpact returns the impact of the GPU with the ID: the scope DEVICE, and the component kind gpu.
func deviceImpact(id string) *incidentv1.Impact {
	return &incidentv1.Impact{Scope: incidentv1.ScopeType_DEVICE, ComponentKind: "gpu",
		Identifier: &incidentv1.Impact_Id{Id: id}}
}

// nodeFailure is a critical failure of the node of the calls with the reason, which a reboot remediates.
func nodeFailure(reason string) *incidentv1.Incident {
	return &incidentv1.Incident{Reason: reason, Impact: []*incidentv1.Impact{nodeImpact()},
		Status:            incidentv1.IncidentStatus_CRITICAL,
		RemediationLadder: []*incidentv1.RemediationStep{{Scope: incidentv1.ScopeType_NODE, SuggestedAction: "REBOOT"}}}
}

// gpuFailure is a critical failure of the GPU with the ID and the reason, which a reset of the GPU remediates.
func gpuFailure(reason, id string) *incidentv1.Incident {
	return &incidentv1.Incident{Reason: reason, Impact: []*incidentv1.Impact{deviceImpact(id)},
		Status: incidentv1.IncidentStatus_CRITICAL, RemediationLadder: []*incidentv1.RemediationStep{
			{Scope: incidentv1.ScopeType_DEVICE, SuggestedAction: "COMPONENT_RESET"}}}
}

// validate sends the incidents in one call through the interceptor, and reports whether the call got to the handler.
func validate(ctx context.Context, method string, caller *grpcauth.Caller,
	incidents ...*incidentv1.Incident) (bool, error) {
	handled := false
	handler := func(context.Context, any) (any, error) {
		handled = true

		return &emptypb.Empty{}, nil
	}

	_, err := NewInterceptor(reportMethod)(grpcauth.ContextWithCaller(ctx, caller),
		&incidentv1.Incidents{Version: 1, Incidents: incidents}, &grpc.UnaryServerInfo{FullMethod: method}, handler)

	return handled, err
}

// caller is the caller that the authorization gives to a call of the agent for the node.
var caller = &grpcauth.Caller{Identity: grpcauth.Identity{Username: agent}, Node: node}

// refusalsOf returns the count of the refusals with the code.
func refusalsOf(code codes.Code) float64 {
	GinkgoHelper()

	value, err := testutil.GetCounterMetricValue(refusals.WithLabelValues(code.String()))
	Expect(err).NotTo(HaveOccurred())

	return value
}

// beRefusal succeeds for a gRPC error with the code, the reason of the incident, and the message.
func beRefusal(code codes.Code, reason, message string) OmegaMatcher {
	return And(WithTransform(status.Code, Equal(code)), WithTransform(func(err error) string {
		return status.Convert(err).Message()
	}, And(HavePrefix(fmt.Sprintf("incident %q: ", reason)), ContainSubstring(message))))
}

// The specs change the second incident of a call, a CRITICAL fault of a GPU, after a good first incident.
var _ = Describe("The validation of a call", func() {
	DescribeTable("refuses the whole call for one bad incident with the code of the refusal and the reason of the "+
		"incident, counts the refusal, and calls no handler", func(ctx SpecContext,
		change func(incident *incidentv1.Incident), code codes.Code, message string) {
		bad := gpuFailure("GpuXidError", "GPU-1")
		change(bad)

		before := refusalsOf(code)
		handled, err := validate(ctx, reportMethod, caller, nodeFailure("DeviceFellOffBus"), bad)

		Expect(err).To(beRefusal(code, bad.GetReason(), message))
		Expect(handled).To(BeFalse())
		Expect(refusalsOf(code)).To(Equal(before + 1))
	},
		Entry("an unknown status", func(incident *incidentv1.Incident) {
			incident.Status = incidentv1.IncidentStatus_INCIDENT_STATUS_UNKNOWN
		}, codes.InvalidArgument, "spec.status"),
		Entry("a reason that is not PascalCase", func(incident *incidentv1.Incident) {
			incident.Reason = "gpuXidError"
		}, codes.InvalidArgument, "spec.reason"),
		Entry("no impact", func(incident *incidentv1.Incident) {
			incident.Impact = nil
		}, codes.InvalidArgument, errNoImpact.Error()),
		Entry("an unknown scope", func(incident *incidentv1.Incident) {
			incident.Impact[0].Scope = incidentv1.ScopeType_SCOPE_TYPE_UNKNOWN
		}, codes.InvalidArgument, "spec.impacts[0].scope"),
		Entry("a component kind with an upper-case letter", func(incident *incidentv1.Incident) {
			incident.Impact[0].ComponentKind = "GPU"
		}, codes.InvalidArgument, "spec.impacts[0].componentKind"),
		Entry("a component kind with a slash", func(incident *incidentv1.Incident) {
			incident.Impact[0].ComponentKind = "gpu/mig"
		}, codes.InvalidArgument, "spec.impacts[0].componentKind"),
		Entry("a label as the identifier", func(incident *incidentv1.Incident) {
			incident.Impact[0].Identifier = &incidentv1.Impact_Label{Label: "rack=rack-10"}
		}, codes.InvalidArgument, "a label names a group of nodes"),
		Entry("a NODE impact of another node", func(incident *incidentv1.Incident) {
			incident.Impact[0] = nodeImpact()
			incident.Impact[0].Identifier = &incidentv1.Impact_Name{Name: "other-node"}
		}, codes.InvalidArgument, `the impact node other-node: an impact with the scope NODE names the node "node-1" `+
			`of the call, not "other-node"`),
		Entry("a NODE impact of another kind", func(incident *incidentv1.Incident) {
			incident.Impact[0] = nodeImpact()
			incident.Impact[0].ComponentKind = "host"
		}, codes.InvalidArgument, `has the component kind node, not "host"`),
		Entry("a DEVICE impact of the kind node", func(incident *incidentv1.Incident) {
			incident.Impact[0].ComponentKind = incidentv1.ComponentKindNode
		}, codes.InvalidArgument, "has a device kind, not node"),
		Entry("a DEVICE impact with no ID and no name", func(incident *incidentv1.Incident) {
			incident.Impact[0].Identifier = nil
		}, codes.InvalidArgument, "the impact of the gpu names no device"),
		Entry("a CRITICAL incident with no remediation step", func(incident *incidentv1.Incident) {
			incident.RemediationLadder = nil
		}, codes.InvalidArgument, errNoAction.Error()),
		Entry("an entity twice in an incident", func(incident *incidentv1.Incident) {
			incident.Impact = append(incident.Impact, deviceImpact("GPU-1"))
		}, codes.InvalidArgument, "names gpu GPU-1 twice: name each entity once for a reason"),
		Entry("an entity twice for a reason, in two incidents with two statuses", func(incident *incidentv1.Incident) {
			incident.Reason, incident.Status = "DeviceFellOffBus", incidentv1.IncidentStatus_RESOLVED
			incident.Impact[0] = nodeImpact()
		}, codes.InvalidArgument, "twice: an entity has one status for a reason"),
		Entry("a reason twice with one status", func(incident *incidentv1.Incident) {
			incident.Reason = "DeviceFellOffBus"
		}, codes.InvalidArgument, "has a second incident with the status CRITICAL"),
		Entry("a node group as the scope of an impact", func(incident *incidentv1.Incident) {
			incident.Impact[0] = &incidentv1.Impact{Scope: incidentv1.ScopeType_NODE_GROUP, ComponentKind: "rack",
				Identifier: &incidentv1.Impact_Label{Label: "rack=rack-10"}}
		}, codes.Unimplemented, errNodeGroup.Error()),
		Entry("a node group as the scope of a step", func(incident *incidentv1.Incident) {
			incident.RemediationLadder[0].Scope = incidentv1.ScopeType_NODE_GROUP
		}, codes.Unimplemented, errNodeGroup.Error()),
		Entry("an INFO incident, which the service does not process, with a NODE impact of another node",
			func(incident *incidentv1.Incident) {
				incident.Status = incidentv1.IncidentStatus_INFO
				incident.Impact[0] = nodeImpact()
				incident.Impact[0].Identifier = &incidentv1.Impact_Name{Name: "other-node"}
			}, codes.InvalidArgument, `not "other-node"`),
		Entry("a dry run, which the service does not process, with no impact", func(incident *incidentv1.Incident) {
			incident.DryRun, incident.Impact = true, nil
		}, codes.InvalidArgument, errNoImpact.Error()),
	)

	It("calls the handler for a valid call: an INFO, a dry run, a RESOLVED and two open incidents",
		func(ctx SpecContext) {
			information := nodeFailure("GpuTemperatureHigh")
			information.Status, information.RemediationLadder = incidentv1.IncidentStatus_INFO, nil
			test := gpuFailure("GpuEccError", "GPU-2")
			test.DryRun = true
			end := gpuFailure("GpuXidError", "GPU-0")
			end.Status, end.RemediationLadder = incidentv1.IncidentStatus_RESOLVED, nil

			handled, err := validate(ctx, reportMethod, caller, information, test, end,
				gpuFailure("GpuXidError", "GPU-1"), nodeFailure("DeviceFellOffBus"))
			Expect(err).NotTo(HaveOccurred())
			Expect(handled).To(BeTrue())
		})

	It("calls the handler of another method with no check", func(ctx SpecContext) {
		handled, err := validate(ctx, "/incident.IncidentServiceV1/Other", nil, &incidentv1.Incident{})
		Expect(err).NotTo(HaveOccurred())
		Expect(handled).To(BeTrue())
	})

	DescribeTable("refuses a call with Unauthenticated when its context has no caller with a node",
		func(ctx SpecContext, caller *grpcauth.Caller) {
			handled, err := validate(ctx, reportMethod, caller, nodeFailure("DeviceFellOffBus"))
			Expect(status.Code(err)).To(Equal(codes.Unauthenticated))
			Expect(handled).To(BeFalse())
		},
		Entry("no caller", nil),
		Entry("a caller with no node", &grpcauth.Caller{Identity: grpcauth.Identity{Username: agent}}),
	)
})
