package authorization

import (
	"context"

	"k8s.io/apiserver/pkg/authorization/authorizer"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// allObjectsFirst asks its delegate first for all the objects of the resource of a request on one object of the API.
type allObjectsFirst struct {
	// delegate decides each check, with SubjectAccessReviews to the kube-apiserver.
	delegate authorizer.Authorizer
}

// allObjects are the attributes of a request on one object, with no name: all the objects of its resource.
type allObjects struct {
	authorizer.Attributes
}

// NewAllObjectsFirst returns delegate with a first check for all the objects, which allows each name when it allows.
func NewAllObjectsFirst(delegate authorizer.Authorizer) authorizer.Authorizer {
	return &allObjectsFirst{delegate: delegate}
}

// Authorize allows a request on one object of the API that delegate allows on all the objects; else it asks delegate.
func (a *allObjectsFirst) Authorize(
	ctx context.Context,
	attributes authorizer.Attributes,
) (authorizer.Decision, string, error) {
	oneObjectOfTheAPI := attributes.IsResourceRequest() &&
		attributes.GetAPIGroup() == incidentv1alpha1.APIGroupName &&
		attributes.GetName() != ""
	if !oneObjectOfTheAPI {
		return a.delegate.Authorize(ctx, attributes)
	}

	decision, reason, err := a.delegate.Authorize(ctx, allObjects{Attributes: attributes})
	if decision == authorizer.DecisionAllow {
		return decision, reason, err
	}

	return a.delegate.Authorize(ctx, attributes)
}

// ConditionsAwareAuthorize returns the decision of Authorize: the delegated authorizer has no conditions.
func (a *allObjectsFirst) ConditionsAwareAuthorize(
	ctx context.Context,
	attributes authorizer.Attributes,
) authorizer.ConditionsAwareDecision {
	return authorizer.ConditionsAwareDecisionFromParts(a.Authorize(ctx, attributes))
}

// EvaluateConditions denies, as an authorizer with no conditions must.
func (a *allObjectsFirst) EvaluateConditions(
	_ context.Context,
	_ authorizer.ConditionsAwareDecision,
	_ authorizer.ConditionsData,
) (authorizer.Decision, string, error) {
	return authorizer.DecisionDeny, "", authorizer.ErrorConditionEvaluationNotSupported
}

// GetName returns no name, which a SubjectAccessReview reads as all the objects of the resource.
func (allObjects) GetName() string {
	return ""
}
