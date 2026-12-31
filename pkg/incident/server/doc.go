// Package server is the gRPC server of the incident gRPC API: its listener, its connections and its run loop.
//
// The metrics, the log and the audit of the calls are the first interceptors. Thus they also record a call that a
// later interceptor refuses. The span of each call starts before the interceptors, as a new trace: the endpoint is
// public, so the context of the caller is only a link. Thus a caller cannot choose the trace, or make the apiserver
// record it.
//
// The metrics are the standard server metrics of go-grpc-middleware, and the open connections. The latency buckets
// start at 0.5 ms, because a call can take less than 10 ms.
//
// The server is ready from the start of Serve to the start of the shutdown. The shutdown stops the background tasks,
// and then the server. One client that does not answer can block GracefulStop, so Stop closes all the connections
// after the stop timeout of 20 seconds. The termination grace period of the pod must be longer.
package server
