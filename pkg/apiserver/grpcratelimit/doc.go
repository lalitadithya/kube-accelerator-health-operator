// Package grpcratelimit holds the limits of the incident gRPC API, as gRPC interceptors.
//
// The first interceptor refuses a call with no token or a malformed token with Unauthenticated (grpcauth.CheckToken),
// with no slot and no TokenReview. Then it refuses each call over the limit of calls in flight at once with
// Unavailable. Thus the calls that wait in a burst cannot fill the memory.
//
// Each rate limit is a token bucket of golang.org/x/time/rate for each key. A request over a rate limit gets
// ResourceExhausted, and takes no token.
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
