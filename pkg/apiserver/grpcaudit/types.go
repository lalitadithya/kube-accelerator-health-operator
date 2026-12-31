package grpcaudit

// DecisionAnnotation is the event annotation of the decision of the authorization: DecisionAllow or DecisionForbid.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/endpoints/filters/authorization.go: decisionAnnotationKey
const DecisionAnnotation = "authorization.k8s.io/decision"

// The values of DecisionAnnotation.
const (
	// DecisionAllow is the decision of a call that the authorization allows.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/endpoints/filters/authorization.go: decisionAllow
	DecisionAllow = "allow"
	// DecisionForbid is the decision of a call that the authorization refuses.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/endpoints/filters/authorization.go: decisionForbid
	DecisionForbid = "forbid"
)

// The user agent of an event.
const (
	// maxUserAgentLength is the longest user agent of an event. A longer one ends with userAgentTruncateSuffix.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/audit/request.go: maxUserAgentLength
	maxUserAgentLength = 1024
	// userAgentTruncateSuffix ends a truncated user agent.
	// Kubernetes: staging/src/k8s.io/apiserver/pkg/audit/request.go: userAgentTruncateSuffix
	userAgentTruncateSuffix = "...TRUNCATED"
)

// statusClientClosedRequest is the HTTP status code of a cancelled call, as google/rpc/code.proto maps it.
const statusClientClosedRequest = 499

// eventKey is the key of the event of a call in the context of the call.
type eventKey struct{}
