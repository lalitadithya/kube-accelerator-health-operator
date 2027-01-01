package authn

import (
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Caller is the authenticated caller of a request: its identity, and the node, agent and subresource of the call.
type Caller struct {
	Identity

	// Node is the node of the call, which the authorization sets: the node of the token, or of the metadata key.
	Node string

	// Agent is the agent of the call, which the authorization sets: namespace/name of the service account.
	Agent string

	// Subresource is the subresource of incidents that allows the call, which the authorization sets.
	Subresource sharedtypes.Subresource
}

// callerKey is the key of the caller in the context of a request.
// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: callerKey
type callerKey struct{}

// The results of a read of the cache of the verdicts, in the metric tokenCacheRequests.
const (
	// cacheHit is a read that finds a verdict.
	cacheHit = "hit"
	// cacheMiss is a read that finds no verdict.
	cacheMiss = "miss"
)

// MaxTokenLength is the longest bearer token of a call, in bytes: about eight times a service account token.
const MaxTokenLength = 8192

// jwsParts is the number of the parts of a compact JWS: the header, the payload and the signature.
const jwsParts = 3

// tokenReviewsResource is the resource of the TokenReviews in the API group authentication.k8s.io.
const tokenReviewsResource = "tokenreviews"

// authorizationHeader is the key of the gRPC metadata with the token.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authorizationHeader
const authorizationHeader = "authorization"

// bearerScheme is the scheme of the authorization header. RFC 7235 makes the scheme case-insensitive.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: bearerScheme
const bearerScheme = "bearer"

// The keys of the extra fields of a TokenReview for the token of a pod: the node field exists since Kubernetes 1.32.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: extraPodUIDKey
const (
	// extraPodUIDKey is the key of the UID of the pod.
	extraPodUIDKey = "authentication.kubernetes.io/pod-uid"
	// extraNodeNameKey is the key of the name of the node of the pod.
	extraNodeNameKey = "authentication.kubernetes.io/node-name"
)

// Identity is the authenticated caller, as the TokenReview tells it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Identity
type Identity struct {
	// Username is the name of the user, such as system:serviceaccount:<namespace>:<name>.
	Username string
	// Groups are the groups of the user.
	Groups []string
	// PodUID is the UID of the pod of the token.
	PodUID string
	// NodeName is the name of the node of the pod, when the pod had a node at the time of the token.
	NodeName string
}

// AuthenticatorOption changes an Authenticator when NewAuthenticator creates it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: ValidatorOption
type AuthenticatorOption func(*Authenticator)

// AuthBackendUnavailableReason marks an Unavailable error of the authentication, before the handler ran.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: AuthBackendUnavailableReason
const AuthBackendUnavailableReason = "AUTH_BACKEND_UNAVAILABLE"

// authErrorDomain is the domain of AuthBackendUnavailableReason.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authErrorDomain
const authErrorDomain = "accelerator-health.node.x-k8s.io"
