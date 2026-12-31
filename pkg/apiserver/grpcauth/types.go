package grpcauth

import (
	"time"
)

// Subresource is a subresource of incidents that a Role of the callers allows with the verb report.
type Subresource string

// The subresources of incidents of the Roles of the callers.
const (
	// SubresourceSelfInfo allows the INFO incidents of the node of the token.
	SubresourceSelfInfo Subresource = "self-info"
	// SubresourceSelfAll allows the incidents of each status of the node of the token.
	SubresourceSelfAll Subresource = "self-all"
	// SubresourceAnyAll allows the incidents of each status of each node.
	SubresourceAnyAll Subresource = "any-all"
)

// accessReviewWindow is the longest time of one SubjectAccessReview, as the retry window of a TokenReview.
const accessReviewWindow = DefaultTokenReviewRetryWindow

// The times that an AccessReviewer keeps an answer.
const (
	// allowedAnswerTTL is the time that the cache keeps an allowed answer, as it keeps an accepted token.
	allowedAnswerTTL = 2 * time.Minute
	// deniedAnswerTTL is the time that the cache keeps a denied answer.
	// Kubernetes: pkg/kubeapiserver/options/authorization.go: NewBuiltInAuthorizationOptions
	deniedAnswerTTL = 30 * time.Second
)

// accessKey is the key of an answer: the user, the groups and the subresource of its review.
type accessKey struct {
	// user is the username of the caller.
	user string
	// groups are the groups of the caller as one quoted list, so that two lists never give one key.
	groups string
	// subresource is the subresource of the review.
	subresource Subresource
}

const (
	// cacheMaxEntries is the default number of the verdicts of the cache, so that its memory has a limit.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheMaxEntries
	cacheMaxEntries = 4096

	// cacheTTL is the time that the cache keeps a verdict.
	// NVSentinel: commons/pkg/grpcauth/cache.go: cacheTTL
	cacheTTL = 2 * time.Minute

	// deniedTokenTTL is the time that the cache keeps the refusal of a token, as it keeps a denied answer.
	deniedTokenTTL = deniedAnswerTTL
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

// authorizationHeader is the key of the gRPC metadata with the token.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authorizationHeader
const authorizationHeader = "authorization"

// bearerScheme is the scheme of the authorization header. RFC 7235 makes the scheme case-insensitive.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: bearerScheme
const bearerScheme = "bearer"

// DefaultTokenReviewRetryWindow is the longest time of one TokenReview with its retries, longer than a short outage.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: DefaultTokenReviewRetryWindow
const DefaultTokenReviewRetryWindow = 8 * time.Second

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

// ValidatorOption changes a Validator when NewValidator creates it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: ValidatorOption
type ValidatorOption func(*Validator)

// AuthBackendUnavailableReason marks an Unavailable error of the authentication, before the handler ran.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: AuthBackendUnavailableReason
const AuthBackendUnavailableReason = "AUTH_BACKEND_UNAVAILABLE"

// authErrorDomain is the domain of AuthBackendUnavailableReason.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authErrorDomain
const authErrorDomain = "accelerator-health.node.x-k8s.io"

// The longest names of the parts of the username of a service account.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: maxNamespaceLen
const (
	// maxNamespaceLen is the longest name of a namespace: a DNS-1123 label.
	maxNamespaceLen = 63
	// maxServiceAccountLen is the longest name of a ServiceAccount: a DNS-1123 subdomain.
	maxServiceAccountLen = 253
)
