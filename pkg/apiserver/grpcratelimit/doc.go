// Package grpcratelimit holds the rate limits of the incident gRPC API, as gRPC interceptors. Each limit is a token
// bucket of golang.org/x/time/rate for each key. A request over a limit gets ResourceExhausted, takes no token, and
// does not reach the handler.
//
// The primary limits count the requests of each node, to stop a client that floods the apiserver. A request counts
// for the node of its call, which the authorization puts in the caller. Thus a monitor of many nodes does not use the
// requests of one node. A call with only INFO incidents has a tier of its own.
//
// The secondary limits count the state changes of each impact, because each change is a write of the Incident. Only
// the handler knows whether a write changes a state. Thus the interceptor reserves a token for each impact, and the
// handler commits the tokens of the changed impacts. Each other token goes back.
//
// Each replica keeps its own buckets: the limit of the cluster is up to the number of the replicas times each limit. A
// bucket with no use for the time that fills it goes away, so the memory has a bound.
package grpcratelimit
