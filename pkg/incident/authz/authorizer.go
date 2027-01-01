package authz

import (
	"context"
	"fmt"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/authn"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Authorizer sends the SubjectAccessReviews of the callers, and keeps their answers. Concurrent use is safe.
type Authorizer struct {
	// clientset sends the SubjectAccessReviews, each with the timeout of the client, and no review again after a 429.
	clientset kubernetes.Interface
	// namespace is the namespace of the Roles and the RoleBindings of the callers.
	namespace string
	// answers keeps the answers, allowed and denied, by accessKey.
	answers *cache.LRUExpireCache
	// reviews shares one SubjectAccessReview among the concurrent misses of one accessKey.
	reviews singleflight.Group
}

// NewAuthorizer returns an Authorizer for the Roles of the namespace, with cacheClock for its cache.
func NewAuthorizer(
	clientset kubernetes.Interface,
	namespace string,
	cacheClock clock.PassiveClock,
) *Authorizer {
	if cacheClock == nil {
		cacheClock = clock.RealClock{}
	}

	return &Authorizer{
		clientset: clientset,
		namespace: namespace,
		answers:   cache.NewLRUExpireCacheWithClock(sharedtypes.AuthCacheEntries, cacheClock),
	}
}

// allowed reports whether the Roles allow the identity report on the subresource, with one shared review for each key.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (a *Authorizer) allowed(
	ctx context.Context,
	identity *authn.Identity,
	subresource sharedtypes.Subresource,
) (bool, error) {
	key := accessKey{
		user:        identity.Username,
		groups:      fmt.Sprintf("%q", identity.Groups),
		subresource: subresource,
	}

	if answer, ok := a.answers.Get(key); ok {
		allowed, _ := answer.(bool)

		return allowed, nil
	}

	if err := ctx.Err(); err != nil {
		return false, status.FromContextError(err).Err()
	}

	reviewKey := fmt.Sprintf("%q %s %s", key.user, key.groups, key.subresource)
	review := a.reviews.DoChan(reviewKey, func() (any, error) {
		return a.review(context.WithoutCancel(ctx), identity, key)
	})

	select {
	case shared := <-review:
		allowed, _ := shared.Val.(bool)

		return allowed, shared.Err
	case <-ctx.Done():
		return false, status.FromContextError(ctx.Err()).Err()
	}
}

// review returns the answer of the cache, or sends one SubjectAccessReview and keeps its answer.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (a *Authorizer) review(ctx context.Context, identity *authn.Identity, key accessKey) (bool, error) {
	if answer, ok := a.answers.Get(key); ok {
		allowed, _ := answer.(bool)

		return allowed, nil
	}

	accessReview := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   identity.Username,
			Groups: identity.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace:   a.namespace,
				Verb:        sharedtypes.ReportVerb,
				Group:       incidentv1alpha1.GroupVersion.Group,
				Resource:    sharedtypes.IncidentsResource,
				Subresource: string(key.subresource),
			},
		},
	}

	review := &authorizationv1.SubjectAccessReview{}

	err := a.clientset.AuthorizationV1().
		RESTClient().
		Post().
		UseProtobufAsDefault().
		Resource(subjectAccessReviewsResource).
		Body(accessReview).
		MaxRetries(0).
		Do(ctx).
		Into(review)
	if err != nil {
		return false, accessReviewError(ctx, err)
	}

	logger := klog.FromContext(ctx)
	logger.V(4).Info("Access reviewed",
		"user", identity.Username,
		"subresource", key.subresource,
		"allowed", review.Status.Allowed,
		"reason", review.Status.Reason,
		"evaluationError", review.Status.EvaluationError)

	ttl := sharedtypes.AuthDeniedTTL
	if review.Status.Allowed {
		ttl = sharedtypes.AuthAllowedTTL
	}

	a.answers.Add(key, review.Status.Allowed, ttl)

	return review.Status.Allowed, nil
}

// accessReviewError returns Unavailable, Internal or the end of the call for a failed SubjectAccessReview.
// NVSentinel: commons/pkg/grpcauth/tokenreview.go: tokenReviewError
func accessReviewError(ctx context.Context, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}

	logger := klog.FromContext(ctx)

	switch {
	case authn.IsRetryableAPIError(err):
		logger.Error(err, "The SubjectAccessReview failed, and the caller can send the request again")

		return authn.WithAuthUnavailableDetail(status.Newf(codes.Unavailable, "the authorization is unavailable: %v", err))
	case apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err):
		logger.Error(err, "The apiserver has no permission to create SubjectAccessReviews")
	default:
		logger.Error(err, "The SubjectAccessReview failed permanently")
	}

	return status.Errorf(codes.Internal, "the authorization failed: %v", err)
}
