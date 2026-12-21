package grpcauth

import (
	"context"
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"

	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// reportMethod is the method of the interceptor in the specs.
const reportMethod = "/incident.IncidentServiceV1/Report"

// nodeLocalCaller returns the caller of the token of a pod on the node, as the authentication puts it in the context.
func nodeLocalCaller(node string) *Caller {
	return &Caller{
		Identity: Identity{Username: "system:serviceaccount:health:health-check", NodeName: node,
			PodName: "health-check", PodUID: "pod-uid"},
		Namespace: "health", ServiceAccount: "health-check",
	}
}

// longCaller returns a node-local caller on node-a whose username has the length.
func longCaller(length int) *Caller {
	caller := nodeLocalCaller("node-a")
	caller.Username += strings.Repeat("x", length-len(caller.Username))

	return caller
}

// privilegedCaller is a caller in the allowlist, with the token of a scheduled pod: it may report for each node.
var privilegedCaller = &Caller{Identity: Identity{Username: "system:serviceaccount:monitoring:switch-monitor",
	PodName: "switch-monitor", PodUID: "pod-uid", NodeName: "node-of-the-monitor"},
	Namespace: "monitoring", ServiceAccount: "switch-monitor", Privileged: true}

// authorize authorizes a call of the method with the caller and metadata nodes, and returns the caller of the handler.
func authorize(ctx context.Context, caller *Caller, method string, nodes ...string) (*Caller, error) {
	if caller != nil {
		ctx = ContextWithCaller(ctx, caller)
	}

	md := metadata.MD{}
	md.Append(incidentv1.NodeMetadataKey, nodes...)

	var handled *Caller

	_, err := NewAuthorizationInterceptor(reportMethod)(metadata.NewIncomingContext(ctx, md), "request",
		&grpc.UnaryServerInfo{FullMethod: method}, func(ctx context.Context, _ any) (any, error) {
			handled = CallerFromContext(ctx)

			return nil, nil
		})

	return handled, err
}

var _ = Describe("The authorization interceptor", func() {
	BeforeEach(RegisterMetrics)

	DescribeTable("gives the handler a copy of the caller with the node of the call, and counts the call by scope",
		func(ctx context.Context, caller *Caller, nodes []string, node, scope string) {
			decisions := authDecisions.WithLabelValues(scope)
			before := counterOf(decisions)

			expected := *caller
			expected.Node = node

			Expect(authorize(ctx, caller, reportMethod, nodes...)).To(Equal(&expected))
			Expect(caller.Node).To(BeEmpty())
			Expect(counterOf(decisions)).To(Equal(before + 1))
		},
		Entry("a node-local caller with no node in the metadata: the node of its token", nodeLocalCaller("node-a"),
			nil, "node-a", scopeNodeLocal),
		Entry("a node-local caller with the node of its token in the metadata", nodeLocalCaller("node-a"),
			[]string{"node-a"}, "node-a", scopeNodeLocal),
		Entry("a privileged caller with one node in the metadata: that node, not the node of its token",
			privilegedCaller, []string{"node-b"}, "node-b", scopePrivileged),
		Entry("a username of 128 characters, the limit of a field manager", longCaller(128), nil, "node-a",
			scopeNodeLocal),
	)

	DescribeTable("refuses a call before the handler, and counts the refusal by reason",
		func(ctx context.Context, caller *Caller, nodes []string, code codes.Code, message, reason string) {
			refusals := authRefusals.WithLabelValues(reason)
			before := counterOf(refusals)

			Expect(authorize(ctx, caller, reportMethod, nodes...)).Error().To(beCode(code, message))
			Expect(counterOf(refusals)).To(Equal(before + 1))
		},
		Entry("a node-local caller with another node in the metadata", nodeLocalCaller("node-a"), []string{"node-b"},
			codes.PermissionDenied, `may report only for the node "node-a" of its token, not for "node-b"`,
			reasonNodeMismatch),
		Entry("a privileged caller with no node in the metadata", privilegedCaller, nil, codes.InvalidArgument,
			"must send the node of the call in the metadata key accelerator-health-node", reasonNodeMissing),
		Entry("a privileged caller with two values in the metadata key of the node", privilegedCaller,
			[]string{"node-a", "node-b"}, codes.InvalidArgument, "has 2 values: send one node name", reasonNodeInvalid),
		Entry("a privileged caller with a value that is not a node name", privilegedCaller, []string{"Node_B"},
			codes.InvalidArgument, `holds "Node_B", which is not a node name`, reasonNodeInvalid),
		Entry("a username of 129 characters, more than a field manager", longCaller(129), nil,
			codes.PermissionDenied, "has 129 characters", reasonAgentTooLong),
	)

	It("refuses a node-local caller whose token has no pod or no node, with PermissionDenied", func(ctx SpecContext) {
		noPod := nodeLocalCaller("node-a")
		noPod.PodName, noPod.PodUID, noPod.NodeName = "", "", ""

		Expect(authorize(ctx, noPod, reportMethod, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "must present a pod-bound token"))
		Expect(authorize(ctx, nodeLocalCaller(""), reportMethod, "node-a")).Error().
			To(beCode(codes.PermissionDenied, "must present a token bound to a scheduled pod"))
	})

	It("refuses a call with no caller with Unauthenticated, and passes a call of another method with no check",
		func(ctx SpecContext) {
			Expect(authorize(ctx, nil, reportMethod, "node-a")).Error().
				To(beCode(codes.Unauthenticated, "no authenticated caller"))

			other := "/incident.IncidentServiceV1/Other"
			unbound := &Caller{Identity: Identity{Username: "system:serviceaccount:health:health-check"}}

			Expect(authorize(ctx, unbound, other, "Node_B", "node-b")).To(BeIdenticalTo(unbound))
			Expect(authorize(ctx, nil, other)).Error().NotTo(HaveOccurred())
		})
})
