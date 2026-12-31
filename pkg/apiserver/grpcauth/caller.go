package grpcauth

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcaudit"
)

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
func NewUnaryServerInterceptor(validator *Validator) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller, err := authenticate(ctx, validator)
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
func authenticate(ctx context.Context, validator *Validator) (*Caller, error) {
	token, present, err := BearerTokenFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if err := checkTokenForm(token, present); err != nil {
		return nil, err
	}

	identity, err := validator.Authenticate(ctx, token)
	if err != nil {
		return nil, err
	}

	return &Caller{Identity: *identity}, nil
}
