// Package grpcauth authenticates the callers of the incident gRPC API of the apiserver. A caller sends the token of a
// service account. The apiserver checks the token with the TokenReview API of the kube-apiserver, and puts the caller
// in the context of the request. The package ports the token check of NVSentinel, and its caller in the context.
//
// The check is stricter than a plain TokenReview. The token must also be for the audience of the apiserver, and the
// review must give that audience back. An authenticator that does not know audiences can accept a token of the
// kube-apiserver and give no audience. Without the check, a token for another service could then reach the apiserver.
//
// The audience says which service a token is for, not which workload has it: each pod can get a token for each
// audience. Thus the package only tells who the caller is. The incident service decides what the caller may report.
package grpcauth

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"
)

// authorizationHeader is the key of the gRPC metadata with the token.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authorizationHeader
const authorizationHeader = "authorization"

// bearerScheme is the scheme of the authorization header. RFC 7235 makes the scheme case-insensitive.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: bearerScheme
const bearerScheme = "bearer"

// DefaultTokenReviewRetryWindow is the longest time of one TokenReview, with its retries. A short outage of the
// kube-apiserver, such as a restart, is shorter, and the request of the caller ends later.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: DefaultTokenReviewRetryWindow
const DefaultTokenReviewRetryWindow = 8 * time.Second

// DefaultTokenReviewBackoff is the time between the attempts of a TokenReview in the retry window.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: DefaultTokenReviewBackoff
var DefaultTokenReviewBackoff = wait.Backoff{Duration: 500 * time.Millisecond, Factor: 2, Jitter: 0.1, Steps: 8}

// The keys of the extra fields of a TokenReview for a token of a pod. The kube-apiserver writes the node of the pod
// into the token when it gives the token. The node fields are in each token of a scheduled pod since Kubernetes 1.32.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: extraPodNameKey
const (
	extraPodNameKey  = "authentication.kubernetes.io/pod-name"
	extraPodUIDKey   = "authentication.kubernetes.io/pod-uid"
	extraNodeNameKey = "authentication.kubernetes.io/node-name"
	extraNodeUIDKey  = "authentication.kubernetes.io/node-uid"
)

// Identity is the authenticated caller, as the TokenReview tells it. Copy it with Clone, because Groups is a slice.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Identity
type Identity struct {
	// Username is the name of the user, such as system:serviceaccount:<namespace>:<name>.
	Username string
	// UID is the UID of the user. For a service account, it is the UID of the ServiceAccount, which a new
	// ServiceAccount with the same name does not get.
	UID string
	// Groups are the groups of the user.
	Groups []string
	// PodName and PodUID are the pod of the token. The TokenReview fails when the pod is gone.
	PodName string
	PodUID  string
	// NodeName and NodeUID are the node of the pod of the token, when the pod was scheduled at the time of the token.
	// The kube-apiserver writes them, so the caller cannot change them.
	NodeName string
	NodeUID  string
}

// Clone returns a copy of the identity that shares no memory with it.
func (i *Identity) Clone() *Identity {
	clone := *i
	clone.Groups = slices.Clone(i.Groups)

	return &clone
}

// Validator authenticates tokens with the TokenReview API. Concurrent use is safe.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator
type Validator struct {
	client   kubernetes.Interface
	audience string

	// cache keeps the recent verdicts, so the requests of one caller cost one TokenReview in a time.
	cache *verdictCache

	// retryWindow, backoff, clock and cacheSize have defaults. The tests change them.
	retryWindow time.Duration
	backoff     wait.Backoff
	clock       clock.PassiveClock
	cacheSize   int
}

// ValidatorOption changes a Validator when NewValidator creates it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: ValidatorOption
type ValidatorOption func(*Validator)

// WithCacheSize sets the number of the verdicts that the cache keeps. The apiserver authenticates the callers of all
// the nodes. Thus the size must be more than the number of their tokens, and the extra tokens of a rotation.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: WithCacheSize
func WithCacheSize(size int) ValidatorOption {
	return func(v *Validator) {
		v.cacheSize = size
	}
}

// WithRetry sets the retry window and the backoff of a TokenReview.
func WithRetry(window time.Duration, backoff wait.Backoff) ValidatorOption {
	return func(v *Validator) {
		v.retryWindow, v.backoff = window, backoff
	}
}

// WithClock sets the clock of the cache.
func WithClock(c clock.PassiveClock) ValidatorOption {
	return func(v *Validator) {
		v.clock = c
	}
}

// NewValidator returns a Validator for tokens of the audience. The audience must not be empty: a TokenReview with no
// audience accepts the token of the kube-apiserver that each pod has.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: NewValidator
func NewValidator(client kubernetes.Interface, audience string, opts ...ValidatorOption) (*Validator, error) {
	if client == nil {
		return nil, errors.New("a client of the kube-apiserver is necessary")
	}

	if audience == "" {
		return nil, errors.New("an audience is necessary")
	}

	v := &Validator{
		client:      client,
		audience:    audience,
		retryWindow: DefaultTokenReviewRetryWindow,
		backoff:     DefaultTokenReviewBackoff,
		clock:       clock.RealClock{},
		cacheSize:   cacheMaxEntries,
	}

	for _, opt := range opts {
		opt(v)
	}

	if v.cacheSize <= 0 {
		return nil, fmt.Errorf("the size of the cache must be positive, got %d", v.cacheSize)
	}

	v.cache = newVerdictCache(v.cacheSize, v.clock)

	return v, nil
}

// Authenticate checks the token with a TokenReview, and returns the identity of the caller. It fails closed: an error
// of the API, a token that the review does not authenticate, or a wrong audience returns an error and no identity.
// The log never has the token.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator.Authenticate
func (v *Validator) Authenticate(ctx context.Context, token string) (*Identity, error) {
	identity, cached := v.cache.get(token)
	if cached {
		tokenCacheRequests.WithLabelValues(cacheHit).Inc()
	} else {
		tokenCacheRequests.WithLabelValues(cacheMiss).Inc()

		var err error

		identity, err = v.authenticateUncached(ctx, token)
		if err != nil {
			return nil, err
		}

		v.cache.put(token, identity)
	}

	klog.FromContext(ctx).V(4).Info("Request authenticated", "user", identity.Username, "userUID", identity.UID,
		"pod", identity.PodName, "podUID", identity.PodUID, "node", identity.NodeName, "nodeUID", identity.NodeUID,
		"cachedVerdict", cached)

	return identity, nil
}

// authenticateUncached sends the TokenReview.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator.authenticateUncached
func (v *Validator) authenticateUncached(ctx context.Context, token string) (*Identity, error) {
	review := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{v.audience}},
	}

	result, err := CreateTokenReview(ctx, v.client, review, v.retryWindow, v.backoff)
	if err != nil {
		return nil, refuse(validatorReason(err), err)
	}

	logger := klog.FromContext(ctx)

	if !result.Status.Authenticated {
		logger.V(2).Info("Token not authenticated", "error", result.Status.Error)

		return nil, refuse(reasonInvalid, status.Errorf(codes.Unauthenticated, "token not authenticated: %s",
			result.Status.Error))
	}

	if !slices.Contains(result.Status.Audiences, v.audience) {
		logger.V(2).Info("Token audience mismatch", "user", result.Status.User.Username,
			"tokenAudiences", result.Status.Audiences, "audience", v.audience)

		return nil, refuse(reasonAudienceMismatch, status.Errorf(codes.Unauthenticated, "the token audiences %v "+
			"do not include the audience %q", result.Status.Audiences, v.audience))
	}

	identity := &Identity{
		Username: result.Status.User.Username,
		UID:      result.Status.User.UID,
		Groups:   slices.Clone(result.Status.User.Groups),
	}

	for _, field := range []struct {
		key string
		dst *string
	}{
		{extraPodNameKey, &identity.PodName},
		{extraPodUIDKey, &identity.PodUID},
		{extraNodeNameKey, &identity.NodeName},
		{extraNodeUIDKey, &identity.NodeUID},
	} {
		value, err := exactlyOneExtraValue(result.Status.User.Extra, field.key)
		if err != nil {
			logger.Error(err, "Rejecting an ambiguous TokenReview", "user", result.Status.User.Username)

			return nil, refuse(reasonReviewAmbiguous, status.Errorf(codes.Unauthenticated, "the token review is "+
				"ambiguous: %v", err))
		}

		*field.dst = value
	}

	return identity, nil
}

// validatorReason returns the reason of a refusal after a failed TokenReview, from the gRPC code of the error: the end
// of the request of the caller, an error that can go away, or a permanent error.
func validatorReason(err error) string {
	code := status.Code(err)
	if code == codes.DeadlineExceeded || code == codes.Canceled {
		return reasonValidatorTimeout
	}

	if code == codes.Unavailable {
		return reasonValidatorUnavailable
	}

	return reasonValidatorError
}

// CreateTokenReview sends a TokenReview. It tries again with a backoff after an error that can go away, and returns a
// gRPC error. It returns a permanent error, such as a right that the apiserver does not have, at once. It also returns
// at once at the end of the request of the caller.
// The window limits the full operation, also the first attempt. The error follows the context of the caller, so the
// end of the window is Unavailable, and not the deadline of the caller.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: CreateTokenReview
func CreateTokenReview(callerCtx context.Context, client kubernetes.Interface, review *authenticationv1.TokenReview,
	window time.Duration, backoff wait.Backoff) (*authenticationv1.TokenReview, error) {
	opCtx, cancel := context.WithTimeout(callerCtx, window)
	defer cancel()

	var (
		result *authenticationv1.TokenReview
		err    error
	)

	waitErr := wait.ExponentialBackoffWithContext(opCtx, backoff, func(attemptCtx context.Context) (bool, error) {
		result, err = client.AuthenticationV1().TokenReviews().Create(attemptCtx, review, metav1.CreateOptions{})

		switch {
		case err == nil:
			return true, nil
		case !isRetryableAPIError(err):
			return false, err
		default:
			return false, nil
		}
	})

	// The loop runs no attempt when opCtx ended before it, for example when the caller stopped its request. Then
	// err is nil, and so is result.
	if err == nil && waitErr != nil {
		err = waitErr
	}

	if err == nil && result == nil {
		err = errors.New("the token review ended with no result")
	}

	if err != nil {
		return nil, tokenReviewError(callerCtx, err)
	}

	return result, nil
}

// exactlyOneExtraValue returns the one value of key in the extra fields of a TokenReview, or "" when the key is not
// there. More than one value is an error: the fields tell who the caller is, so the apiserver does not choose one.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: exactlyOneExtraValue
func exactlyOneExtraValue(extra map[string]authenticationv1.ExtraValue, key string) (string, error) {
	values, present := extra[key]
	if !present {
		return "", nil
	}

	if len(values) != 1 {
		return "", fmt.Errorf("expected exactly one value for %q, got %d", key, len(values))
	}

	return values[0], nil
}

// BearerTokenFromContext returns the bearer token of the gRPC metadata of the request. It reports false when the
// request has no authorization header. A header that is not a bearer token, and more than one header, are errors.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: BearerTokenFromContext
func BearerTokenFromContext(ctx context.Context) (string, bool, error) {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return "", false, nil
	}

	headers := md.Get(authorizationHeader)
	if len(headers) == 0 {
		return "", false, nil
	}

	// The caller must not choose which of two credentials the server checks.
	if len(headers) > 1 {
		return "", false, status.Error(codes.Unauthenticated, "multiple authorization headers")
	}

	scheme, token, found := strings.Cut(headers[0], " ")
	if !found || !strings.EqualFold(scheme, bearerScheme) {
		return "", false, status.Error(codes.Unauthenticated, "the authorization header must use the Bearer scheme")
	}

	if token == "" {
		return "", false, status.Error(codes.Unauthenticated, "empty bearer token")
	}

	return token, true, nil
}

// AuthBackendUnavailableReason marks an Unavailable error of the authentication, before the handler ran. Unavailable
// alone does not tell whether the server or the TokenReview API is not available.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: AuthBackendUnavailableReason
const AuthBackendUnavailableReason = "AUTH_BACKEND_UNAVAILABLE"

// authErrorDomain is the domain of the reason above.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authErrorDomain
const authErrorDomain = "accelerator-health.node.x-k8s.io"

// withAuthUnavailableDetail adds the reason above to st. When it cannot add it, it returns st with no detail.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: withAuthUnavailableDetail
func withAuthUnavailableDetail(st *status.Status) error {
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: AuthBackendUnavailableReason, Domain: authErrorDomain})
	if err != nil {
		return st.Err()
	}

	return detailed.Err()
}

// IsAuthBackendUnavailable reports whether err is an outage of the authentication, before the handler ran, and not
// a server that is not available.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: IsAuthBackendUnavailable
func IsAuthBackendUnavailable(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		return false
	}

	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.ErrorInfo)
		if ok && info.GetReason() == AuthBackendUnavailableReason && info.GetDomain() == authErrorDomain {
			return true
		}
	}

	return false
}

// tokenReviewError returns the gRPC status of a failed TokenReview. An error that can go away is Unavailable, so the
// caller sends the request again. A permanent error, such as no right to create a TokenReview, is Internal.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: tokenReviewError
func tokenReviewError(ctx context.Context, err error) error {
	// The caller stopped its request, or its deadline came. The kube-apiserver has no fault.
	if ctxErr := ctx.Err(); ctxErr != nil {
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return status.Errorf(codes.DeadlineExceeded, "token validation deadline exceeded: %v", err)
		}

		return status.Errorf(codes.Canceled, "token validation canceled: %v", err)
	}

	logger := klog.FromContext(ctx)

	if isRetryableAPIError(err) {
		logger.Error(err, "The TokenReview failed, and the caller can send the request again")

		return withAuthUnavailableDetail(status.Newf(codes.Unavailable, "token validation unavailable: %v", err))
	}

	if apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err) {
		logger.Error(err, "The apiserver cannot create TokenReviews: its ClusterRole must give create on "+
			"authentication.k8s.io/tokenreviews, as system:auth-delegator does")
	} else {
		logger.Error(err, "The TokenReview failed permanently")
	}

	return status.Errorf(codes.Internal, "token validation failed: %v", err)
}

// isRetryableAPIError reports whether a TokenReview error can go away. No right and a bad request are errors of the
// configuration. Each other error, such as a timeout, a limit or a connection error, can go away.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: isRetryableAPIError
func isRetryableAPIError(err error) bool {
	switch {
	case apierrors.IsUnauthorized(err), apierrors.IsForbidden(err), apierrors.IsBadRequest(err),
		apierrors.IsInvalid(err), apierrors.IsNotFound(err), apierrors.IsMethodNotSupported(err),
		apierrors.IsRequestEntityTooLargeError(err):
		return false
	default:
		return true
	}
}

// canonicalUsername matches the username of a service account, as the kube-apiserver gives it. The lengths of the
// parts have their own check.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: canonicalUsername
var canonicalUsername = regexp.MustCompile(
	`^system:serviceaccount:([a-z0-9]([-a-z0-9]*[a-z0-9])?):` +
		`([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)$`)

// The longest name of a namespace (a DNS-1123 label), and of a ServiceAccount (a DNS-1123 subdomain).
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: maxNamespaceLen
const (
	maxNamespaceLen      = 63
	maxServiceAccountLen = 253
)

// ValidateServiceAccountUsername checks that sa is a username that the kube-apiserver can give. Thus an entry of an
// allowlist that can never match stops the start.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: ValidateServiceAccountUsername
func ValidateServiceAccountUsername(sa string) error {
	m := canonicalUsername.FindStringSubmatch(sa)
	if m == nil {
		return fmt.Errorf("%q is not the username of a service account: want system:serviceaccount:<namespace>:<name> "+
			"with a DNS-1123 label as namespace and a DNS-1123 subdomain as name, with no space and no capital", sa)
	}

	if namespace := m[1]; len(namespace) > maxNamespaceLen {
		return fmt.Errorf("%q has a namespace of %d characters; the limit is %d", sa, len(namespace), maxNamespaceLen)
	}

	if name := m[3]; len(name) > maxServiceAccountLen {
		return fmt.Errorf("%q has a ServiceAccount name of %d characters; the limit is %d", sa, len(name),
			maxServiceAccountLen)
	}

	return nil
}
