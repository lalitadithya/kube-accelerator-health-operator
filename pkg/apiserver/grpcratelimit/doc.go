// Package grpcratelimit holds the limits of the incident gRPC API, as a gRPC tap handle and gRPC interceptors.
//
// The tap handle takes a slot of the limit of calls in flight before gRPC reads a request. A call over the limit gets
// ResourceExhausted at once, with no decode and no audit event. The end of the stream of a call gives its slot back.
//
// Each rate limit is a token bucket of golang.org/x/time/rate for each key. A request over a rate limit gets
// ResourceExhausted, and takes no token.
//
// The primary limits count the requests of each node, to stop a client that floods the apiserver. A call with only
// INFO incidents has a tier of its own.
//
// The secondary limits count the state changes of each impact, because each change is a write of the Incident. Only
// the handler knows whether a write changes a state. Thus the interceptor reserves a token for each impact, and the
// handler commits the tokens of the changed impacts.
//
// Each replica keeps its own limits. A bucket with no use for the time that fills it goes away.
package grpcratelimit
