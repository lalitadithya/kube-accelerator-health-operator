package grpcauth

import (
	"context"
	"errors"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
)

// reportMethod is the method of the interceptor in the specs.
const reportMethod = "/incident.IncidentServiceV1/Report"

// nodesOfRequest is the NodesOf of the specs: the request is the list of its nodes, or an error.
func nodesOfRequest(req any) ([]string, error) {
	if err, ok := req.(error); ok {
		return nil, err
	}

	nodes, _ := req.([]string)

	return nodes, nil
}

// nodeLocalCaller returns the caller of the token of a pod on the node: not privileged, with the pod and the name of
// the node, as the authentication puts it in the context.
func nodeLocalCaller(node string) *Caller {
	return &Caller{
		Identity: Identity{Username: "system:serviceaccount:health:health-check", NodeName: node,
			PodName: "health-check", PodUID: "pod-uid"},
		Namespace: "health", ServiceAccount: "health-check",
	}
}

// privilegedCaller is a caller in the allowlist, with the token of a scheduled pod: it may report for each node.
var privilegedCaller = &Caller{Identity: Identity{Username: "system:serviceaccount:monitoring:switch-monitor",
	PodName: "switch-monitor", PodUID: "pod-uid", NodeName: "node-of-the-monitor"},
	Namespace: "monitoring", ServiceAccount: "switch-monitor", Privileged: true}

// authorize runs the authorization interceptor for the request of the caller, with a handler that counts its calls.
func authorize(ctx context.Context, caller *Caller, method string, req any) (int, error) {
	if caller != nil {
		ctx = ContextWithCaller(ctx, caller)
	}

	calls := 0

	_, err := NewAuthorizationInterceptor(reportMethod, nodesOfRequest)(ctx, req,
		&grpc.UnaryServerInfo{FullMethod: method}, func(context.Context, any) (any, error) {
			calls++

			return nil, nil
		})

	return calls, err
}

var _ = Describe("The authorization interceptor", func() {
	It("lets a node-local caller report for the node name of its token", func(ctx SpecContext) {
		Expect(authorize(ctx, nodeLocalCaller("node-a"), reportMethod, []string{"node-a"})).To(Equal(1))
	})

	It("refuses a node-local caller that reports for another node with PermissionDenied, before the handler",
		func(ctx SpecContext) {
			calls, err := authorize(ctx, nodeLocalCaller("node-a"), reportMethod, []string{"node-a", "node-b"})
			Expect(err).To(beCode(codes.PermissionDenied, `may report only for the node "node-a" of its token, not `+
				`for "node-b"`))
			Expect(calls).To(BeZero())
		})

	It("refuses a node-local caller whose token has no pod or no node, with PermissionDenied", func(ctx SpecContext) {
		noPod := nodeLocalCaller("node-a")
		noPod.PodName, noPod.PodUID, noPod.NodeName = "", "", ""

		calls, err := authorize(ctx, noPod, reportMethod, []string{"node-a"})
		Expect(err).To(beCode(codes.PermissionDenied, "must present a pod-bound token"))
		Expect(calls).To(BeZero())

		noNode := nodeLocalCaller("")

		calls, err = authorize(ctx, noNode, reportMethod, []string{"node-a"})
		Expect(err).To(beCode(codes.PermissionDenied, "must present a token bound to a scheduled pod"))
		Expect(calls).To(BeZero())
	})

	It("lets a privileged caller report for each node", func(ctx SpecContext) {
		Expect(authorize(ctx, privilegedCaller, reportMethod, []string{"node-a", "node-b"})).To(Equal(1))
	})

	It("refuses a request with no caller with Unauthenticated, and a batch with no valid node with InvalidArgument; "+
		"it lets another method through", func(ctx SpecContext) {
		_, err := authorize(ctx, nil, reportMethod, []string{"node-a"})
		Expect(err).To(beCode(codes.Unauthenticated, "no authenticated caller"))

		_, err = authorize(ctx, privilegedCaller, reportMethod, errors.New("incident 0: no node"))
		Expect(err).To(beCode(codes.InvalidArgument, "incident 0: no node"))

		Expect(authorize(ctx, nil, "/incident.IncidentServiceV1/Other", []string{"node-a"})).To(Equal(1))
	})
})
