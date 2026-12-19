package grpcauth

// This file is the authorization of the reports: which nodes a caller may report for. It ports the node binding of
// the platform connector of NVSentinel. The node of an incident goes as it is to the quarantine, the drain and the
// remediation of that node. A caller that names the wrong node can make the pipeline cordon, drain and reboot that
// node. Thus the interceptor checks the node of each incident against the caller, before the handler.

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// NodesOf returns the nodes that a request reports for, from the request message, in order and with no repeat. An
// error refuses the request with InvalidArgument. The incident service gives it for its batches.
type NodesOf func(req any) ([]string, error)

// NewAuthorizationInterceptor returns an interceptor of the method that authorizes the caller in the context for the
// nodes of the request. It runs after the authentication. Each caller must send the token of a scheduled pod (see
// requireAttestedOrigin). A privileged caller may then report for each node. Each other caller is node-local: each
// incident must be of the node of its token. Else the request is PermissionDenied for the full batch, and the handler
// does not run. Other methods go to the handler.
//
// The check reads no Node: the kube-apiserver writes the node of the pod into the token, so the caller cannot change
// it. The incident service reads the UID of the Node when it writes an Incident.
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

// authorizeNodes checks the token and the nodes of a request against the caller, with no read. Without a local node,
// the node of the token is the node of a node-local caller.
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

// requireAttestedOrigin refuses a caller whose token the kube-apiserver did not bind to a scheduled pod. The token is
// the only proof of the node of a caller. A privileged caller can make the pipeline cordon, drain and reboot each
// node. Thus each token must trace to a pod that runs on a node:
//   - a token with no pod, such as the token of `kubectl create token` with no bound object, can come from anywhere.
//     This is true for its whole lifetime;
//   - a token of a pod with no node names no node. A pod that never gets a node is easy to make, for example with a
//     node selector that no node matches.
//
// The messages are those of NVSentinel, for a privileged caller (cross-node) and for a node-local caller.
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
