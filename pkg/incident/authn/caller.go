package authn

import (
	"context"

	"google.golang.org/grpc"
	"k8s.io/klog/v2"

	incidentaudit "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/audit"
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

// NewAuthenticationInterceptor returns an interceptor that authenticates each call and puts its caller in the context.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: NewNodeBindingInterceptor
func NewAuthenticationInterceptor(authenticator *Authenticator) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		caller, err := authenticate(ctx, authenticator)
		if err != nil {
			CountRefusal(err)

			return nil, err
		}

		incidentaudit.LogUser(ctx, caller.Username, caller.Groups)

		logger := klog.FromContext(ctx).WithValues("caller", caller.Username)
		logger.V(4).Info("Caller authenticated", "node", caller.NodeName)

		return handler(ContextWithCaller(klog.NewContext(ctx, logger), caller), req)
	}
}

// authenticate returns the caller of the bearer token of the request, or the gRPC refusal.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.resolveScope
func authenticate(ctx context.Context, authenticator *Authenticator) (*Caller, error) {
	token, present, err := BearerTokenFromContext(ctx)
	if err != nil {
		return nil, err
	}

	if err := checkTokenForm(token, present); err != nil {
		return nil, err
	}

	identity, err := authenticator.Authenticate(ctx, token)
	if err != nil {
		return nil, err
	}

	return &Caller{Identity: *identity}, nil
}
