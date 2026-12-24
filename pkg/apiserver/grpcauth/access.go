package grpcauth

import (
	"context"
	"fmt"
	"time"

	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	authorizationv1 "k8s.io/api/authorization/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/cache"
	"k8s.io/client-go/kubernetes"
	"k8s.io/klog/v2"
	"k8s.io/utils/clock"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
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

// The verb and the resource of the SubjectAccessReviews of the callers.
const (
	// reportVerb is the verb of a report.
	reportVerb = "report"
	// incidentsResource is the resource of the subresources.
	incidentsResource = "incidents"
)

// AccessReviewer sends the SubjectAccessReviews of the callers, and keeps their answers. Concurrent use is safe.
type AccessReviewer struct {
	// clientset sends the SubjectAccessReviews.
	clientset kubernetes.Interface
	// namespace is the namespace of the Roles and the RoleBindings of the callers.
	namespace string
	// answers keeps the answers, allowed and denied, by accessKey.
	answers *cache.LRUExpireCache
	// reviews shares one SubjectAccessReview among the concurrent misses of one accessKey.
	reviews singleflight.Group
}

// accessKey is the key of an answer: the user, the groups and the subresource of its review.
type accessKey struct {
	// user is the username of the caller.
	user string
	// groups are the groups of the caller as one quoted list, so that two lists never give one key.
	groups string
	// subresource is the subresource of the review.
	subresource Subresource
}

// NewAccessReviewer returns an AccessReviewer for the Roles of the namespace, with cacheClock for its cache.
func NewAccessReviewer(
	clientset kubernetes.Interface,
	namespace string,
	cacheClock clock.PassiveClock,
) *AccessReviewer {
	if cacheClock == nil {
		cacheClock = clock.RealClock{}
	}

	return &AccessReviewer{
		clientset: clientset,
		namespace: namespace,
		answers:   cache.NewLRUExpireCacheWithClock(cacheMaxEntries, cacheClock),
	}
}

// allowed reports whether the Roles allow the identity report on the subresource, with one shared review for each key.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (r *AccessReviewer) allowed(ctx context.Context, identity *Identity, subresource Subresource) (bool, error) {
	key := accessKey{
		user:        identity.Username,
		groups:      fmt.Sprintf("%q", identity.Groups),
		subresource: subresource,
	}

	if answer, ok := r.answers.Get(key); ok {
		allowed, _ := answer.(bool)

		return allowed, nil
	}

	if err := ctx.Err(); err != nil {
		return false, status.FromContextError(err).Err()
	}

	reviewKey := fmt.Sprintf("%q %s %s", key.user, key.groups, key.subresource)
	review := r.reviews.DoChan(reviewKey, func() (any, error) {
		return r.review(context.WithoutCancel(ctx), identity, key)
	})

	select {
	case shared := <-review:
		allowed, _ := shared.Val.(bool)

		return allowed, shared.Err
	case <-ctx.Done():
		return false, status.FromContextError(ctx.Err()).Err()
	}
}

// review returns the answer of the cache, or sends a SubjectAccessReview in accessReviewWindow and keeps its answer.
// NVSentinel: platform-connectors/pkg/transformers/metadata/transformer.go: Augmentor.readMetadata
func (r *AccessReviewer) review(ctx context.Context, identity *Identity, key accessKey) (bool, error) {
	if answer, ok := r.answers.Get(key); ok {
		allowed, _ := answer.(bool)

		return allowed, nil
	}

	windowCtx, cancel := context.WithTimeout(ctx, accessReviewWindow)
	defer cancel()

	accessReview := &authorizationv1.SubjectAccessReview{
		Spec: authorizationv1.SubjectAccessReviewSpec{
			User:   identity.Username,
			Groups: identity.Groups,
			ResourceAttributes: &authorizationv1.ResourceAttributes{
				Namespace:   r.namespace,
				Verb:        reportVerb,
				Group:       incidentv1alpha1.GroupVersion.Group,
				Resource:    incidentsResource,
				Subresource: string(key.subresource),
			},
		},
	}

	review, err := r.clientset.AuthorizationV1().
		SubjectAccessReviews().
		Create(windowCtx, accessReview, metav1.CreateOptions{})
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

	ttl := deniedAnswerTTL
	if review.Status.Allowed {
		ttl = allowedAnswerTTL
	}

	r.answers.Add(key, review.Status.Allowed, ttl)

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
	case isRetryableAPIError(err):
		logger.Error(err, "The SubjectAccessReview failed, and the caller can send the request again")

		return withAuthUnavailableDetail(status.Newf(codes.Unavailable, "the authorization is unavailable: %v", err))
	case apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err):
		logger.Error(err, "The apiserver has no permission to create SubjectAccessReviews")
	default:
		logger.Error(err, "The SubjectAccessReview failed permanently")
	}

	return status.Errorf(codes.Internal, "the authorization failed: %v", err)
}
