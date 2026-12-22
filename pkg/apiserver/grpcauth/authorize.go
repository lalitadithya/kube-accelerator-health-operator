package grpcauth

import (
	"context"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
)

// NewAuthorizationInterceptor returns an interceptor that authorizes the caller, and sets its node and its agent.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor() grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller := CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		authorized, err := authorize(ctx, caller)
		if err != nil {
			authRefusals.WithLabelValues(status.Code(err).String()).Inc()

			return nil, err
		}

		scope := scopeNodeLocal
		if caller.Privileged {
			scope = scopePrivileged
		}

		authDecisions.WithLabelValues(scope).Inc()

		return handler(ContextWithCaller(ctx, authorized), req)
	}
}

// authorize returns the caller with the node and the agent of the call, or the refusal.
func authorize(ctx context.Context, caller *Caller) (*Caller, error) {
	node, err := authorizeNode(ctx, caller)
	if err != nil {
		return nil, err
	}

	agent, err := agentOf(caller.Username)
	if err != nil {
		return nil, err
	}

	authorized := *caller
	authorized.Node, authorized.Agent = node, agent

	return &authorized, nil
}

// agentOf returns the agent of the username of a service account as namespace/name, or the refusal.
func agentOf(username string) (string, error) {
	namespace, name, err := serviceaccount.SplitUsername(username)
	if err != nil {
		return "", status.Errorf(codes.PermissionDenied, "the caller %q is not a service account: %v", username, err)
	}

	agent := namespace + "/" + name
	if len(agent) > incidentvalidation.MaxAgentLength {
		return "", status.Errorf(codes.PermissionDenied, "the agent %q has %d characters: an agent has at most %d "+
			"characters", agent, len(agent), incidentvalidation.MaxAgentLength)
	}

	return agent, nil
}

// authorizeNode returns the node of the call, with no read: the node of the token, or the metadata of a privileged one.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.scopeForIdentity
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireNodeNames
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.validateBatch
func authorizeNode(ctx context.Context, caller *Caller) (string, error) {
	if err := requireAttestedOrigin(caller); err != nil {
		return "", err
	}

	node, err := metadataNode(ctx)

	switch {
	case err != nil:
		return "", err
	case caller.Privileged && node == "":
		return "", status.Errorf(codes.InvalidArgument, "the privileged caller %q must send the node of the call in "+
			"the metadata key %s", caller.Username, incidentv1.NodeMetadataKey)
	case caller.Privileged:
		return node, nil
	case node != "" && node != caller.NodeName:
		return "", status.Errorf(codes.PermissionDenied, "the caller %q may report only for the node %q of its "+
			"token, not for %q: only a privileged service account may report for other nodes", caller.Username,
			caller.NodeName, node)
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
		return "", status.Errorf(codes.InvalidArgument, "the metadata key %s has %d values: send one node name",
			incidentv1.NodeMetadataKey, len(values))
	}

	if errs := validation.IsDNS1123Subdomain(values[0]); len(errs) > 0 {
		return "", status.Errorf(codes.InvalidArgument, "the metadata key %s holds %q, which is not a node name: %s",
			incidentv1.NodeMetadataKey, values[0], strings.Join(errs, ", "))
	}

	return values[0], nil
}

// requireAttestedOrigin refuses a caller whose token the kube-apiserver did not bind to a scheduled pod.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireAttestedOrigin
func requireAttestedOrigin(caller *Caller) error {
	crossNode := caller.Privileged

	if caller.PodUID == "" {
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
