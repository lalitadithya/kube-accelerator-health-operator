// Package grpcaudit writes an audit.k8s.io event for each call of the incident gRPC API: the event that an API server
// writes for a request.
//
// The interceptor runs before the authentication, the authorization, the validation and the rate limits. Thus it also
// records a call that they refuse. The authentication logs the user of the call, and the authorization logs its node
// and three annotations: the agent, the subresource of incidents that allows the call, and the decision. A call with no
// authenticated user has no user.
//
// At the end of the call, the audit policy of the apiserver decides the level. It gets the user, the verb report, and
// the Incident of the node in the API group of the CRDs. The event has the stage ResponseComplete, and the gRPC code of
// the call as an HTTP status code. The levels Request and RequestResponse add the request and the response as JSON. The
// sink gets the event before the reply.
//
// Two types of calls get no event. The tap of the limit of calls in flight refuses a call before gRPC reads it, and
// the metric accelerator_health_grpc_rate_limit_refusals_total{limit="inflight"} counts it. gRPC refuses a message
// that it cannot decode before the interceptors.
package grpcaudit
