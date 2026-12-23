package grpcauth

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcaudit"
)

// serviceAccountPrefix starts the username of a service account: system:serviceaccount:<namespace>:<name>.
const serviceAccountPrefix = "system:serviceaccount:"

// Caller is the authenticated caller of a request: its identity, and the node, agent and subresource of the call.
type Caller struct {
	Identity

	// Node is the node of the call, which the authorization sets: the node of the token, or of the metadata key.
	Node string

	// Agent is the agent of the call, which the authorization sets: namespace/name of the service account.
	Agent string

	// Subresource is the subresource of incidents that allows the call, which the authorization sets.
	Subresource Subresource
}

// callerKey is the key of the caller in the context of a request.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: callerKey
type callerKey struct{}

// ContextWithCaller returns ctx with the caller.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: ContextWithCaller
func ContextWithCaller(ctx context.Context, caller *Caller) context.Context {
	return context.WithValue(ctx, callerKey{}, caller)
}

// CallerFromContext returns the caller that the interceptor put in the context of the request, or nil.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: CallerFromContext
func CallerFromContext(ctx context.Context) *Caller {
	caller, _ := ctx.Value(callerKey{}).(*Caller)

	return caller
}

// Authenticator authenticates a token, and returns the identity of its caller.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: TokenValidator
type Authenticator interface {
	// Authenticate returns the identity of the caller of the token with a nil error, or an error.
	Authenticate(ctx context.Context, token string) (*Identity, error)
}

// ServiceAccountUsername returns the username of the service account <namespace>:<name>, or an error for a bad one.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: validateServiceAccountUsername
func ServiceAccountUsername(account string) (string, error) {
	namespace, name, found := strings.Cut(account, ":")
	if !found || strings.Contains(name, ":") {
		return "", fmt.Errorf("the service account %q must be <namespace>:<name>", account)
	}

	username := serviceAccountPrefix + namespace + ":" + name
	if err := ValidateServiceAccountUsername(username); err != nil {
		return "", fmt.Errorf("failed to check the username of the service account %q: %w", account, err)
	}

	return username, nil
}

// NewUnaryServerInterceptor returns an interceptor that authenticates each request and puts its caller in the context.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: NewNodeBindingInterceptor
func NewUnaryServerInterceptor(authenticator Authenticator) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller, err := authenticate(ctx, authenticator)
		if err != nil {
			authRefusals.WithLabelValues(status.Code(err).String()).Inc()

			return nil, err
		}

		grpcaudit.LogUser(ctx, caller.Username, caller.Groups)

		logger := klog.FromContext(ctx).WithValues("caller", caller.Username)
		logger.V(4).Info("Caller authenticated", "node", caller.NodeName)

		return handler(ContextWithCaller(klog.NewContext(ctx, logger), caller), req)
	}
}

// authenticate returns the caller of the bearer token of the request, or the gRPC refusal.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.resolveScope
func authenticate(ctx context.Context, authenticator Authenticator) (*Caller, error) {
	token, present, err := BearerTokenFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if !present {
		return nil, status.Error(codes.Unauthenticated, "the request has no token: send the token of a service "+
			"account in the metadata authorization, as Bearer <token>")
	}

	identity, err := authenticator.Authenticate(ctx, token)
	if err != nil {
		return nil, err
	}

	return &Caller{Identity: *identity}, nil
}
