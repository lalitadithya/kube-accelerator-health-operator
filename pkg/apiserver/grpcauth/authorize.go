package grpcauth

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NodesOf returns the nodes that a request reports for, in order and with no repeat, or an error for a bad request.
type NodesOf func(req any) ([]string, error)

// NewAuthorizationInterceptor returns an interceptor that authorizes the caller of the method for the request nodes.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor(method string, nodesOf NodesOf) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != method {
			return handler(ctx, req)
		}

		caller := CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		nodes, err := nodesOf(req)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, err.Error())
		}

		if err := authorizeNodes(caller, nodes); err != nil {
			return nil, err
		}

		scope := scopeNodeLocal
		if caller.Privileged {
			scope = scopePrivileged
		}

		authDecisions.WithLabelValues(scope).Inc()

		return handler(ctx, req)
	}
}

// authorizeNodes checks the token and the nodes of a request against the caller, with no read.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.scopeForIdentity
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.validateBatch
func authorizeNodes(caller *Caller, nodes []string) error {
	if err := requireAttestedOrigin(caller); err != nil {
		return err
	}

	if caller.Privileged {
		return nil
	}

	for _, node := range nodes {
		if node != caller.NodeName {
			return refuse(reasonNodeMismatch, status.Errorf(codes.PermissionDenied, "the caller %q may report only "+
				"for the node %q of its token, not for %q: only a privileged service account may report for other "+
				"nodes", caller.Username, caller.NodeName, node))
		}
	}

	return nil
}

// requireAttestedOrigin refuses a caller whose token the kube-apiserver did not bind to a scheduled pod.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireAttestedOrigin
func requireAttestedOrigin(caller *Caller) error {
	crossNode := caller.Privileged

	prefix := ""
	if crossNode {
		prefix = crossNodePrefix
	}

	if caller.PodUID == "" {
		authRefusals.WithLabelValues(prefix + reasonUnboundToken).Inc()

		if crossNode {
			return status.Errorf(codes.PermissionDenied,
				"service account %q may name other nodes only with a pod-bound token; "+
					"this credential has no pod binding (a token minted outside a pod cannot be traced to one)",
				caller.Username)
		}

		return status.Errorf(codes.PermissionDenied,
			"service account %q must present a pod-bound token; this credential has no pod binding "+
				"(a token minted outside a pod cannot be traced to one)", caller.Username)
	}

	if caller.NodeName == "" {
		authRefusals.WithLabelValues(prefix + reasonNodeClaimAbsent).Inc()

		if crossNode {
			return status.Errorf(codes.PermissionDenied,
				"service account %q may name other nodes only with a token bound to a scheduled pod; "+
					"this credential carries no node claim", caller.Username)
		}

		return status.Errorf(codes.PermissionDenied,
			"service account %q must present a token bound to a scheduled pod; this credential carries no "+
				"node claim, so there is no node its events could be pinned to", caller.Username)
	}

	return nil
}
