package authorization

import (
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

// allObjects are the attributes of a request on one object, with no name: all the objects of its resource.
type allObjects struct {
	authorizer.Attributes
}

// GetName returns no name, which a SubjectAccessReview reads as all the objects of the resource.
func (allObjects) GetName() string {
	return ""
}
