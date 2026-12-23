// Package grpcaudit writes an audit.k8s.io event for each call of the incident gRPC API, as a Kubernetes API server
// does for a request.
//
// The interceptor runs before the limit of calls in flight and the authentication, so it also records a refused call.
// The authentication logs the user of the call, and the authorization logs its node and three annotations: the agent,
// the subresource of incidents that allows the call, and the decision. A call with no authenticated user has no user,
// as in Kubernetes.
//
// At the end of the call, the audit policy of the apiserver decides the level. It gets the user, the verb report, and
// the Incident of the node in the API group of the CRDs. The event has the stage ResponseComplete, and the gRPC code of
// the call as an HTTP status code. The levels Request and RequestResponse add the request and the response as JSON. The
// sink gets the event before the reply.
//
// A message that gRPC cannot decode gets no event: gRPC refuses it before the interceptors.
package grpcaudit
