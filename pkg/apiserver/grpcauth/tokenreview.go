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

// DefaultTokenReviewRetryWindow is the longest time of one TokenReview with its retries, longer than a short outage.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: DefaultTokenReviewRetryWindow
const DefaultTokenReviewRetryWindow = 8 * time.Second

// DefaultTokenReviewBackoff is the time between the attempts of a TokenReview in the retry window.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: DefaultTokenReviewBackoff
var DefaultTokenReviewBackoff = wait.Backoff{Duration: 500 * time.Millisecond, Factor: 2, Jitter: 0.1, Steps: 8}

// The keys of the extra fields of a TokenReview for the token of a pod: the node fields exist since Kubernetes 1.32.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: extraPodNameKey
const (
	// extraPodNameKey is the key of the name of the pod.
	extraPodNameKey = "authentication.kubernetes.io/pod-name"
	// extraPodUIDKey is the key of the UID of the pod.
	extraPodUIDKey = "authentication.kubernetes.io/pod-uid"
	// extraNodeNameKey is the key of the name of the node of the pod.
	extraNodeNameKey = "authentication.kubernetes.io/node-name"
	// extraNodeUIDKey is the key of the UID of the node of the pod.
	extraNodeUIDKey = "authentication.kubernetes.io/node-uid"
)

// Identity is the authenticated caller, as the TokenReview tells it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Identity
type Identity struct {
	// Username is the name of the user, such as system:serviceaccount:<namespace>:<name>.
	Username string
	// UID is the UID of the user: for a service account, the UID of the ServiceAccount.
	UID string
	// Groups are the groups of the user.
	Groups []string
	// PodName is the name of the pod of the token.
	PodName string
	// PodUID is the UID of the pod of the token.
	PodUID string
	// NodeName is the name of the node of the pod, when the pod had a node at the time of the token.
	NodeName string
	// NodeUID is the UID of the node of the pod, when the pod had a node at the time of the token.
	NodeUID string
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
	// client sends the TokenReviews.
	client kubernetes.Interface
	// audience is the audience that each token must have.
	audience string

	// cache keeps the recent verdicts.
	cache *verdictCache

	// retryWindow is the longest time of one TokenReview with its retries.
	retryWindow time.Duration
	// backoff is the time between the attempts of a TokenReview.
	backoff wait.Backoff
	// clock gives the time of the cache.
	clock clock.PassiveClock
	// cacheSize is the number of the verdicts that the cache keeps.
	cacheSize int
}

// ValidatorOption changes a Validator when NewValidator creates it.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: ValidatorOption
type ValidatorOption func(*Validator)

// WithCacheSize sets the number of the verdicts that the cache keeps: more than the tokens of all the callers.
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

// NewValidator returns a Validator for the tokens of the audience, which must not be empty.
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

// Authenticate returns the identity of the caller of the token, from the cache or from a TokenReview.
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

// validatorReason returns the reason of a refusal after a failed TokenReview, from the gRPC code of the error.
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

// CreateTokenReview sends a TokenReview, and tries again in the window after an error that can go away.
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

// exactlyOneExtraValue returns the value of key in the extra fields of a TokenReview, or an error for two values.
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

// BearerTokenFromContext returns the bearer token of the request, false for no authorization header, or an error.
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

// AuthBackendUnavailableReason marks an Unavailable error of the authentication, before the handler ran.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: AuthBackendUnavailableReason
const AuthBackendUnavailableReason = "AUTH_BACKEND_UNAVAILABLE"

// authErrorDomain is the domain of AuthBackendUnavailableReason.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: authErrorDomain
const authErrorDomain = "accelerator-health.node.x-k8s.io"

// withAuthUnavailableDetail adds the detail AuthBackendUnavailableReason to st, when it can, and returns its error.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: withAuthUnavailableDetail
func withAuthUnavailableDetail(st *status.Status) error {
	detailed, err := st.WithDetails(&errdetails.ErrorInfo{Reason: AuthBackendUnavailableReason, Domain: authErrorDomain})
	if err != nil {
		return st.Err()
	}

	return detailed.Err()
}

// IsAuthBackendUnavailable reports whether err is an outage of the authentication, and not of the server.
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

// tokenReviewError returns the gRPC error of a failed TokenReview: Unavailable, Internal, or the end of the request.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: tokenReviewError
func tokenReviewError(ctx context.Context, err error) error {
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

// isRetryableAPIError reports whether a TokenReview error can go away: each error but a fault of the configuration.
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

// canonicalUsername matches the username of a service account, as the kube-apiserver gives it, with no length check.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: canonicalUsername
var canonicalUsername = regexp.MustCompile(
	`^system:serviceaccount:([a-z0-9]([-a-z0-9]*[a-z0-9])?):` +
		`([a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*)$`)

// The longest names of the parts of the username of a service account.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: maxNamespaceLen
const (
	// maxNamespaceLen is the longest name of a namespace: a DNS-1123 label.
	maxNamespaceLen = 63
	// maxServiceAccountLen is the longest name of a ServiceAccount: a DNS-1123 subdomain.
	maxServiceAccountLen = 253
)

// ValidateServiceAccountUsername checks that sa is a username that the kube-apiserver can give.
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
