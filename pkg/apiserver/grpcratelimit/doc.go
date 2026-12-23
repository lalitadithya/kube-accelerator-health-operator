// Package grpcratelimit holds the limits of the incident gRPC API, as gRPC interceptors.
//
// The limit of calls in flight is the first interceptor, before the authentication. It refuses each call over the
// limit at once with Unavailable. Thus in a burst of reports, the calls that wait cannot fill the memory.
//
// Each rate limit is a token bucket of golang.org/x/time/rate for each key. A request over a rate limit gets
// ResourceExhausted, takes no token, and does not reach the handler.
//
// The primary limits count the requests of each node, to stop a client that floods the apiserver. A request counts
// for the node of its call, which the authorization puts in the caller. A call with only INFO incidents has a tier of
// its own.
//
// The secondary limits count the state changes of each impact, because each change is a write of the Incident. Only
// the handler knows whether a write changes a state. Thus the interceptor reserves a token for each impact, and the
// handler commits the tokens of the changed impacts.
//
// Each replica keeps its own limits. A bucket with no use for the time that fills it goes away.
package grpcratelimit
