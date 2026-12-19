package grpcauth

import (
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
)

// serviceAccountPrefix starts the username of a service account: system:serviceaccount:<namespace>:<name>.
const serviceAccountPrefix = "system:serviceaccount:"

// Caller is the authenticated caller of a request: the identity of its token, the service account of the identity,
// and its right to report for each node.
type Caller struct {
	Identity

	// Namespace and ServiceAccount are the service account of the token. They are empty for another kind of user.
	Namespace      string
	ServiceAccount string

	// Privileged tells that the service account is in the allowlist of the apiserver. A privileged caller may report
	// for each node, for example a monitor of the switches of a rack, with the token of a scheduled pod. Each other
	// caller may report only for the node of its pod.
	Privileged bool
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

// Authenticator authenticates a token, and returns the identity of its caller. A nil error comes with an identity.
// *Validator is an Authenticator.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: TokenValidator
type Authenticator interface {
	Authenticate(ctx context.Context, token string) (*Identity, error)
}

// PrivilegedUsernames returns the usernames of the service accounts <namespace>:<name>. An entry that the
// kube-apiserver can never give as a username is an error, so it stops the start.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: crossNodeSet
func PrivilegedUsernames(accounts []string) (map[string]struct{}, error) {
	usernames := make(map[string]struct{}, len(accounts))

	for _, account := range accounts {
		namespace, name, found := strings.Cut(account, ":")
		if !found || strings.Contains(name, ":") {
			return nil, fmt.Errorf("the privileged service account %q must be <namespace>:<name>", account)
		}

		username := serviceAccountPrefix + namespace + ":" + name
		if err := ValidateServiceAccountUsername(username); err != nil {
			return nil, fmt.Errorf("the privileged service account %q: %w", account, err)
		}

		usernames[username] = struct{}{}
	}

	return usernames, nil
}

// NewUnaryServerInterceptor returns a gRPC interceptor that authenticates each request with the bearer token of its
// metadata. It puts the caller in the context of the request, for the handler. A request with no token, with a token
// that the TokenReview refuses, or with a token for another audience is Unauthenticated. When the TokenReview API is
// not available, the request is Unavailable, and the caller sends it again. The interceptor has no mode that lets a
// request through with no authentication.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: NewNodeBindingInterceptor
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: nodeBinder.resolveScope
func NewUnaryServerInterceptor(authenticator Authenticator,
	privileged map[string]struct{}) grpc.UnaryServerInterceptor {
	RegisterMetrics()

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		token, present, err := BearerTokenFromContext(ctx)
		if err != nil {
			return nil, refuse(reasonMalformed, err)
		}

		if !present {
			return nil, refuse(reasonMissing, status.Error(codes.Unauthenticated, "the request has no token: "+
				"send the token of a service account in the metadata authorization, as Bearer <token>"))
		}

		identity, err := authenticator.Authenticate(ctx, token)
		if err != nil {
			return nil, err
		}

		// A nil identity with a nil error breaks the contract of Authenticator. It fails the request, and does not
		// stop the server.
		if identity == nil {
			return nil, status.Error(codes.Internal, "the token validation returned no identity")
		}

		caller := newCaller(identity, privileged)

		// Each later line of the call names the caller, and so does the log line of the call.
		logger := klog.FromContext(ctx).WithValues("caller", caller.Username)
		logger.V(4).Info("Caller authenticated", "privileged", caller.Privileged, "node", caller.NodeName)

		if record := grpcserver.CallRecordFromContext(ctx); record != nil {
			record.Caller = caller.Username
		}

		return handler(ContextWithCaller(klog.NewContext(ctx, logger), caller), req)
	}
}

// newCaller returns the caller of an identity. The identity names a service account when its username has the prefix
// of a service account.
func newCaller(identity *Identity, privileged map[string]struct{}) *Caller {
	caller := &Caller{Identity: *identity.Clone()}

	if rest, ok := strings.CutPrefix(identity.Username, serviceAccountPrefix); ok {
		caller.Namespace, caller.ServiceAccount, _ = strings.Cut(rest, ":")
	}

	_, caller.Privileged = privileged[identity.Username]

	return caller
}
