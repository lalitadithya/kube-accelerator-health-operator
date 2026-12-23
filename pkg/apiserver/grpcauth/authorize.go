package grpcauth

import (
	"context"
	"strings"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apiserver/pkg/authentication/serviceaccount"

	incidentvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcaudit"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// ownNodeSubresources are the subresources that allow a call for the node of the token, in the order of the reviews.
var ownNodeSubresources = []Subresource{SubresourceSelfAll, SubresourceAnyAll, SubresourceSelfInfo}

// NewAuthorizationInterceptor returns an interceptor that authorizes a call, and sets its node, agent and subresource.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor(reviewer *AccessReviewer) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller := CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		authorized, err := authorize(ctx, reviewer, caller)
		if err != nil {
			authRefusals.WithLabelValues(status.Code(err).String()).Inc()

			if status.Code(err) == codes.PermissionDenied {
				grpcaudit.AddAnnotation(ctx, grpcaudit.DecisionAnnotation, grpcaudit.DecisionForbid)
			}

			return nil, err
		}

		authDecisions.WithLabelValues(string(authorized.Subresource)).Inc()
		grpcaudit.AddAnnotation(ctx, grpcaudit.SubresourceAnnotation, string(authorized.Subresource))
		grpcaudit.AddAnnotation(ctx, grpcaudit.DecisionAnnotation, grpcaudit.DecisionAllow)

		return handler(ContextWithCaller(ctx, authorized), req)
	}
}

// authorize returns the caller with the agent, the node and the subresource of the call, or the refusal.
func authorize(ctx context.Context, reviewer *AccessReviewer, caller *Caller) (*Caller, error) {
	if err := requireAttestedOrigin(caller); err != nil {
		return nil, err
	}

	agent, err := agentOf(caller.Username)
	if err != nil {
		return nil, err
	}

	grpcaudit.AddAnnotation(ctx, grpcaudit.AgentAnnotation, agent)

	node, err := metadataNode(ctx)
	if err != nil {
		return nil, err
	}

	authorized := *caller
	authorized.Agent = agent

	if node != "" && node != caller.NodeName {
		grpcaudit.LogNode(ctx, node)
		trace.SpanFromContext(ctx).SetAttributes(tracing.NodeKey.String(node))
		authorized.Node, authorized.Subresource, err = otherNode(ctx, reviewer, caller, node)
	} else {
		grpcaudit.LogNode(ctx, caller.NodeName)
		trace.SpanFromContext(ctx).SetAttributes(tracing.NodeKey.String(caller.NodeName))
		authorized.Node, authorized.Subresource, err = ownNode(ctx, reviewer, caller)
	}

	if err != nil {
		return nil, err
	}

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

// ownNode returns the node of the token and the first subresource of ownNodeSubresources that allows the caller.
func ownNode(ctx context.Context, reviewer *AccessReviewer, caller *Caller) (string, Subresource, error) {
	for _, subresource := range ownNodeSubresources {
		allowed, err := reviewer.allowed(ctx, &caller.Identity, subresource)
		if err != nil {
			return "", "", err
		}

		if allowed {
			return caller.NodeName, subresource, nil
		}
	}

	return "", "", status.Errorf(codes.PermissionDenied, "the caller %q may not report: it needs the verb %s on "+
		"%s/%s, %s/%s or %s/%s in the namespace %s", caller.Username, reportVerb, incidentsResource, SubresourceSelfInfo,
		incidentsResource, SubresourceSelfAll, incidentsResource, SubresourceAnyAll, reviewer.namespace)
}

// otherNode returns the node of the metadata for a caller with any-all, or the refusal for another node.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.validateBatch
func otherNode(ctx context.Context, reviewer *AccessReviewer, caller *Caller, node string) (string, Subresource,
	error) {
	allowed, err := reviewer.allowed(ctx, &caller.Identity, SubresourceAnyAll)
	if err != nil {
		return "", "", err
	}

	if !allowed {
		return "", "", status.Errorf(codes.PermissionDenied, "the caller %q may report only for the node %q of its "+
			"token, not for %q: a call for another node needs the verb %s on %s/%s in the namespace %s",
			caller.Username, caller.NodeName, node, reportVerb, incidentsResource, SubresourceAnyAll,
			reviewer.namespace)
	}

	return node, SubresourceAnyAll, nil
}

// requireAttestedOrigin refuses a caller whose token the kube-apiserver did not bind to a scheduled pod.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireAttestedOrigin
func requireAttestedOrigin(caller *Caller) error {
	if caller.PodUID == "" {
		return status.Errorf(codes.PermissionDenied,
			"service account %q must present a pod-bound token; this credential has no pod binding "+
				"(a token minted outside a pod cannot be traced to one)", caller.Username)
	}

	if caller.NodeName == "" {
		return status.Errorf(codes.PermissionDenied,
			"service account %q must present a token bound to a scheduled pod; this credential carries no "+
				"node claim, so there is no node its events could be pinned to", caller.Username)
	}

	return nil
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
