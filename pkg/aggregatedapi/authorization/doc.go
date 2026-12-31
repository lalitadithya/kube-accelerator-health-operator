// Package authorization checks a request on one object of the API of the apiserver first for all the objects of its
// resource. Thus one SubjectAccessReview serves the requests of a user on many objects.
//
// The delegated authorizer asks the kube-apiserver with a SubjectAccessReview, and caches each answer. The key of an
// answer holds the name of the object, so a check with the name misses the cache for each new Incident.
//
// The authorizer first asks with the same attributes and no name. In the API of the SubjectAccessReviews, no name
// means all the objects of the resource. RBAC allows it only by a rule with no resourceNames, and such a rule allows
// each name. Thus an allowed answer also allows the object of the request. A denial, no opinion or an error leads to
// the check with the name, so that a rule with resourceNames keeps its effect. Such a user costs one more review, and
// the cache keeps that denial too.
//
// An authorization webhook of the kube-apiserver must read no name in the same way. A webhook that allows all the
// objects of a resource but denies one of them loses that denial in the API of the apiserver.
package authorization
