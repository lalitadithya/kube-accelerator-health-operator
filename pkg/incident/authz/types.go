package authz

import (
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// accessKey is the key of an answer: the user, the groups and the subresource of its review.
type accessKey struct {
	// user is the username of the caller.
	user string
	// groups are the groups of the caller as one quoted list, so that two lists never give one key.
	groups string
	// subresource is the subresource of the review.
	subresource sharedtypes.Subresource
}

// subjectAccessReviewsResource is the resource of the SubjectAccessReviews in the API group authorization.k8s.io.
const subjectAccessReviewsResource = "subjectaccessreviews"
