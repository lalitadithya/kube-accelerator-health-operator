package grpcauth

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident"
)

// NewAuthorizationInterceptor returns an interceptor that authorizes the caller of the method, and sets its node.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor(method string) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if info.FullMethod != method {
			return handler(ctx, req)
		}

		caller := CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		node, err := authorizeNode(ctx, caller)
		if err != nil {
			return nil, err
		}

		scope := scopeNodeLocal
		if caller.Privileged {
			scope = scopePrivileged
		}

		authDecisions.WithLabelValues(scope).Inc()

		authorized := *caller
		authorized.Node = node

		return handler(ContextWithCaller(ctx, &authorized), req)
	}
}

// authorizeNode returns the node of the call, with no read: the node of the token, or the metadata of a privileged one.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.scopeForIdentity
func authorizeNode(ctx context.Context, caller *Caller) (string, error) {
	if err := requireAttestedOrigin(caller); err != nil {
		return "", err
	}

	if len(caller.Username) > incidentvalidation.MaxAgentLength {
		return "", refuse(reasonAgentTooLong, status.Errorf(codes.PermissionDenied, "the username %q has %d "+
			"characters: the agent is the field manager of the Incidents, which has at most %d characters",
			caller.Username, len(caller.Username), incidentvalidation.MaxAgentLength))
	}

	node, err := metadataNode(ctx)

	switch {
	case err != nil:
		return "", err
	case caller.Privileged && node == "":
		return "", refuse(reasonNodeMissing, status.Errorf(codes.InvalidArgument, "the privileged caller %q must "+
			"send the node of the call in the metadata key %s", caller.Username, incidentv1.NodeMetadataKey))
	case caller.Privileged:
		return node, nil
	case node != "" && node != caller.NodeName:
		return "", refuse(reasonNodeMismatch, status.Errorf(codes.PermissionDenied, "the caller %q may report only "+
			"for the node %q of its token, not for %q: only a privileged service account may report for other nodes",
			caller.Username, caller.NodeName, node))
	}

	return caller.NodeName, nil
}

// metadataNode returns the node in the metadata key of the node, empty when the call has none, or the refusal.
func metadataNode(ctx context.Context) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	values := md.Get(incidentv1.NodeMetadataKey)

	switch {
	case len(values) == 0:
		return "", nil
	case len(values) > 1:
		return "", refuse(reasonNodeInvalid, status.Errorf(codes.InvalidArgument, "the metadata key %s has %d "+
			"values: send one node name", incidentv1.NodeMetadataKey, len(values)))
	}

	if errs := validation.IsDNS1123Subdomain(values[0]); len(errs) > 0 {
		return "", refuse(reasonNodeInvalid, status.Errorf(codes.InvalidArgument, "the metadata key %s holds %q, "+
			"which is not a node name: %s", incidentv1.NodeMetadataKey, values[0], strings.Join(errs, ", ")))
	}

	return values[0], nil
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
