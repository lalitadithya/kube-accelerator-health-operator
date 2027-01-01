package authn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"golang.org/x/sync/singleflight"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	authenticationv1 "k8s.io/api/authentication/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Authenticator authenticates tokens with the TokenReview API. Concurrent use is safe.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator
type Authenticator struct {
	// clientset sends the TokenReviews, each with the timeout of the client, and no review again after a 429.
	clientset kubernetes.Interface
	// audience is the audience that each token must have.
	audience string

	// cache keeps the recent verdicts.
	cache *verdictCache
	// reviews shares one TokenReview among the concurrent misses of one token.
	reviews singleflight.Group

	// clock gives the time of the cache.
	clock clock.PassiveClock
	// cacheSize is the number of the verdicts that the cache keeps.
	cacheSize int
}

// WithCacheSize sets the number of the verdicts that the cache keeps: more than the tokens of all the callers.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: WithCacheSize
func WithCacheSize(size int) AuthenticatorOption {
	return func(authenticator *Authenticator) {
		authenticator.cacheSize = size
	}
}

// NewAuthenticator returns an Authenticator for the tokens of the audience, which must not be empty.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: NewValidator
func NewAuthenticator(clientset kubernetes.Interface, audience string, opts ...AuthenticatorOption) *Authenticator {
	authenticator := &Authenticator{
		clientset: clientset,
		audience:  audience,
		clock:     clock.RealClock{},
		cacheSize: sharedtypes.AuthCacheEntries,
	}

	for _, opt := range opts {
		opt(authenticator)
	}

	authenticator.cache = newVerdictCache(authenticator.cacheSize, authenticator.clock)

	return authenticator
}

// Authenticate returns the identity of the caller of the token, from the cache or from a TokenReview.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator.Authenticate
func (a *Authenticator) Authenticate(ctx context.Context, token string) (*Identity, error) {
	if refusal := a.cache.refusal(token); refusal != nil {
		tokenCacheRequests.WithLabelValues(cacheHit).Inc()

		return nil, refusal
	}

	identity, cached := a.cache.get(token)
	if cached {
		tokenCacheRequests.WithLabelValues(cacheHit).Inc()
	} else {
		tokenCacheRequests.WithLabelValues(cacheMiss).Inc()

		var err error

		identity, err = a.sharedReview(ctx, token)
		if err != nil {
			return nil, err
		}
	}

	logger := klog.FromContext(ctx)
	logger.V(4).Info("Request authenticated",
		"user", identity.Username,
		"podUID", identity.PodUID,
		"node", identity.NodeName,
		"cachedVerdict", cached)

	return identity, nil
}

// sharedReview returns the identity of the token from one TokenReview that the concurrent misses of the token share.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (a *Authenticator) sharedReview(ctx context.Context, token string) (*Identity, error) {
	if err := ctx.Err(); err != nil {
		return nil, tokenReviewError(ctx, err)
	}

	review := a.reviews.DoChan(token, func() (any, error) {
		return a.review(context.WithoutCancel(ctx), token)
	})

	select {
	case shared := <-review:
		if shared.Err != nil {
			return nil, shared.Err
		}

		identity, _ := shared.Val.(Identity)

		return &identity, nil
	case <-ctx.Done():
		return nil, tokenReviewError(ctx, ctx.Err())
	}
}

// review returns the identity of the token from the cache, or from a TokenReview whose verdict it keeps in the cache.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (a *Authenticator) review(ctx context.Context, token string) (Identity, error) {
	if refusal := a.cache.refusal(token); refusal != nil {
		return Identity{}, refusal
	}

	if identity, cached := a.cache.get(token); cached {
		return *identity, nil
	}

	identity, err := a.authenticateUncached(ctx, token)
	if err != nil {
		denied := status.Code(err) == codes.Unauthenticated
		if denied {
			a.cache.deny(token, err)
		}

		return Identity{}, err
	}

	a.cache.put(token, identity)

	return *identity, nil
}

// authenticateUncached sends one TokenReview, and returns the identity that it accepts, or the gRPC refusal.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: Validator.authenticateUncached
func (a *Authenticator) authenticateUncached(ctx context.Context, token string) (*Identity, error) {
	review := &authenticationv1.TokenReview{
		Spec: authenticationv1.TokenReviewSpec{Token: token, Audiences: []string{a.audience}},
	}

	result := &authenticationv1.TokenReview{}

	err := a.clientset.AuthenticationV1().
		RESTClient().
		Post().
		UseProtobufAsDefault().
		Resource(tokenReviewsResource).
		Body(review).
		MaxRetries(0).
		Do(ctx).
		Into(result)
	if err != nil {
		return nil, tokenReviewError(ctx, err)
	}

	logger := klog.FromContext(ctx)

	if !result.Status.Authenticated {
		logger.V(2).Info("Token not authenticated", "error", result.Status.Error)

		return nil, status.Errorf(codes.Unauthenticated, "token not authenticated: %s", result.Status.Error)
	}

	if !slices.Contains(result.Status.Audiences, a.audience) {
		logger.V(2).Info("Token audience mismatch",
			"user", result.Status.User.Username,
			"tokenAudiences", result.Status.Audiences,
			"audience", a.audience)

		return nil, status.Errorf(
			codes.Unauthenticated,
			"the token audiences %v do not include the audience %q",
			result.Status.Audiences,
			a.audience,
		)
	}

	identity := &Identity{Username: result.Status.User.Username, Groups: result.Status.User.Groups}

	for _, field := range []struct {
		key string
		dst *string
	}{
		{extraPodUIDKey, &identity.PodUID},
		{extraNodeNameKey, &identity.NodeName},
	} {
		value, err := exactlyOneExtraValue(result.Status.User.Extra, field.key)
		if err != nil {
			logger.Error(err, "Rejecting an ambiguous TokenReview", "user", result.Status.User.Username)

			return nil, status.Errorf(codes.Unauthenticated, "the token review is ambiguous: %v", err)
		}

		*field.dst = value
	}

	return identity, nil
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

// WithAuthUnavailableDetail adds the detail AuthBackendUnavailableReason to st, when it can, and returns its error.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: withAuthUnavailableDetail
func WithAuthUnavailableDetail(st *status.Status) error {
	errorInfo := &errdetails.ErrorInfo{
		Reason: AuthBackendUnavailableReason,
		Domain: authErrorDomain,
	}

	detailed, err := st.WithDetails(errorInfo)
	if err != nil {
		return st.Err()
	}

	return detailed.Err()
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

	if IsRetryableAPIError(err) {
		logger.Error(err, "The TokenReview failed, and the caller can send the request again")

		return WithAuthUnavailableDetail(status.Newf(codes.Unavailable, "token validation unavailable: %v", err))
	}

	if apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err) {
		logger.Error(err, "The apiserver has no permission to create TokenReviews")
	} else {
		logger.Error(err, "The TokenReview failed permanently")
	}

	return status.Errorf(codes.Internal, "token validation failed: %v", err)
}

// IsRetryableAPIError reports whether the error of a review can go away: each error but a fault of the configuration.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: isRetryableAPIError
func IsRetryableAPIError(err error) bool {
	switch {
	case apierrors.IsUnauthorized(err), apierrors.IsForbidden(err), apierrors.IsBadRequest(err),
		apierrors.IsInvalid(err), apierrors.IsNotFound(err), apierrors.IsMethodNotSupported(err),
		apierrors.IsRequestEntityTooLargeError(err):
		return false
	default:
		return true
	}
}
