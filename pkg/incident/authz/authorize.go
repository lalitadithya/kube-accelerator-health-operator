package authz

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

	internalvalidation "github.com/lalitadithya/kube-accelerator-health-operator/api/internalversion/validation"
	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	incidentaudit "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/audit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	incidentv1 "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/models"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// ownNodeSubresources are the subresources that allow a call for the named node of the token, in the order of reviews.
var ownNodeSubresources = []sharedtypes.Subresource{
	sharedtypes.SubresourceSelfAll,
	sharedtypes.SubresourceAnyAll,
	sharedtypes.SubresourceSelfInfo,
}

// tokenNodeSubresources are the subresources that allow a call that names no node, in the order of the reviews.
var tokenNodeSubresources = []sharedtypes.Subresource{
	sharedtypes.SubresourceSelfAll,
	sharedtypes.SubresourceSelfInfo,
}

// NewAuthorizationInterceptor returns an interceptor that authorizes a call, and sets its node, agent and subresource.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.intercept
func NewAuthorizationInterceptor(authorizer *Authorizer) grpc.UnaryServerInterceptor {
	authn.RegisterMetrics()
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller := authn.CallerFromContext(ctx)
		if caller == nil {
			return nil, status.Error(codes.Unauthenticated, "the request has no authenticated caller")
		}

		authorized, err := authorize(ctx, authorizer, caller)
		if err != nil {
			authn.CountRefusal(err)

			if status.Code(err) == codes.PermissionDenied {
				incidentaudit.AddAnnotation(ctx, incidentaudit.DecisionAnnotation, incidentaudit.DecisionForbid)
			}

			return nil, err
		}

		authDecisions.WithLabelValues(string(authorized.Subresource)).Inc()
		incidentaudit.AddAnnotation(ctx, incidentv1alpha1.AuditSubresourceAnnotation, string(authorized.Subresource))
		incidentaudit.AddAnnotation(ctx, incidentaudit.DecisionAnnotation, incidentaudit.DecisionAllow)

		return handler(authn.ContextWithCaller(ctx, authorized), req)
	}
}

// authorize returns the caller with the agent, the node and the subresource of the call, or the refusal.
func authorize(ctx context.Context, authorizer *Authorizer, caller *authn.Caller) (*authn.Caller, error) {
	if err := requireAttestedOrigin(caller); err != nil {
		return nil, err
	}

	agent, err := agentOf(caller.Username)
	if err != nil {
		return nil, err
	}

	incidentaudit.AddAnnotation(ctx, incidentv1alpha1.AuditAgentAnnotation, agent)

	nodeName, err := metadataNode(ctx)
	if err != nil {
		return nil, err
	}

	authorized := *caller
	authorized.Agent = agent

	callNode := caller.NodeName
	if nodeName != "" {
		callNode = nodeName
	}

	incidentaudit.LogNode(ctx, callNode)
	trace.SpanFromContext(ctx).SetAttributes(tracing.NodeKey.String(callNode))

	switch nodeName {
	case "":
		authorized.Subresource, err = authorizeTokenNode(ctx, authorizer, caller)
	case caller.NodeName:
		authorized.Subresource, err = authorizeOwnNode(ctx, authorizer, caller)
	default:
		authorized.Subresource, err = authorizeOtherNode(ctx, authorizer, caller, nodeName)
	}

	if err != nil {
		return nil, err
	}

	authorized.Node = callNode

	return &authorized, nil
}

// agentOf returns the agent of the username of a service account as namespace/name, or the refusal.
func agentOf(username string) (string, error) {
	namespace, name, err := serviceaccount.SplitUsername(username)
	if err != nil {
		return "", status.Errorf(codes.PermissionDenied, "the caller %q is not a service account: %v", username, err)
	}

	agent := namespace + "/" + name
	if len(agent) > internalvalidation.MaxAgentLength {
		return "", status.Errorf(
			codes.PermissionDenied,
			"the agent %q has %d characters: an agent has at most %d characters",
			agent,
			len(agent),
			internalvalidation.MaxAgentLength,
		)
	}

	return agent, nil
}

// authorizeOwnNode returns the first subresource of ownNodeSubresources that allows the caller, or the refusal.
func authorizeOwnNode(
	ctx context.Context,
	authorizer *Authorizer,
	caller *authn.Caller,
) (sharedtypes.Subresource, error) {
	subresource, err := firstAllowed(ctx, authorizer, caller, ownNodeSubresources)
	if err != nil {
		return "", err
	}

	if subresource == "" {
		return "", status.Errorf(codes.PermissionDenied, "the caller %q may not report", caller.Username)
	}

	return subresource, nil
}

// authorizeTokenNode returns the subresource of a call that names no node, or the refusal: any-all needs a named node.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireNodeNames
func authorizeTokenNode(
	ctx context.Context,
	authorizer *Authorizer,
	caller *authn.Caller,
) (sharedtypes.Subresource, error) {
	subresource, err := firstAllowed(ctx, authorizer, caller, tokenNodeSubresources)
	if err != nil {
		return "", err
	}

	if subresource != "" {
		return subresource, nil
	}

	crossNode, err := authorizer.allowed(ctx, &caller.Identity, sharedtypes.SubresourceAnyAll)
	if err != nil {
		return "", err
	}

	if crossNode {
		return "", status.Errorf(
			codes.InvalidArgument,
			"the caller %q may report for each node, so the call must name its node in the metadata key %s",
			caller.Username,
			incidentv1.NodeMetadataKey,
		)
	}

	return "", status.Errorf(codes.PermissionDenied, "the caller %q may not report", caller.Username)
}

// firstAllowed returns the first of the subresources that allows the caller, or empty for none.
func firstAllowed(
	ctx context.Context,
	authorizer *Authorizer,
	caller *authn.Caller,
	subresources []sharedtypes.Subresource,
) (sharedtypes.Subresource, error) {
	for _, subresource := range subresources {
		allowed, err := authorizer.allowed(ctx, &caller.Identity, subresource)
		if err != nil {
			return "", err
		}

		if allowed {
			return subresource, nil
		}
	}

	return "", nil
}

// authorizeOtherNode returns any-all for a caller with any-all, or the refusal of a call for another node.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.validateBatch
func authorizeOtherNode(
	ctx context.Context,
	authorizer *Authorizer,
	caller *authn.Caller,
	nodeName string,
) (sharedtypes.Subresource, error) {
	allowed, err := authorizer.allowed(ctx, &caller.Identity, sharedtypes.SubresourceAnyAll)
	if err != nil {
		return "", err
	}

	if !allowed {
		return "", status.Errorf(
			codes.PermissionDenied,
			"the caller %q may report only for the node %q of its token, not for %q",
			caller.Username,
			caller.NodeName,
			nodeName,
		)
	}

	return sharedtypes.SubresourceAnyAll, nil
}

// requireAttestedOrigin refuses a caller whose token the kube-apiserver did not bind to a scheduled pod.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.requireAttestedOrigin
func requireAttestedOrigin(caller *authn.Caller) error {
	if caller.PodUID == "" {
		return status.Errorf(codes.PermissionDenied, "the token of the service account %q has no pod", caller.Username)
	}

	if caller.NodeName == "" {
		return status.Errorf(codes.PermissionDenied, "the token of the service account %q has no node", caller.Username)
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
		return "", status.Errorf(
			codes.InvalidArgument,
			"the metadata key %s has %d values",
			incidentv1.NodeMetadataKey,
			len(values),
		)
	}

	if errs := validation.IsDNS1123Subdomain(values[0]); len(errs) > 0 {
		return "", status.Errorf(
			codes.InvalidArgument,
			"the metadata key %s holds %q, which is not a node name: %s",
			incidentv1.NodeMetadataKey,
			values[0],
			strings.Join(errs, ", "),
		)
	}

	return values[0], nil
}
