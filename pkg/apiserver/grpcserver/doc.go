// Package grpcserver holds the gRPC server of the apiserver: its listener, its connections and its run loop. It does
// for the gRPC API what k8s.io/apiserver/pkg/server does for the HTTP API.
//
// The metrics and the log of the calls are the first interceptors, so they also count and log a call that a later
// interceptor refuses. The span of each call starts before the interceptors, as a new trace: the endpoint is public,
// so the context of the caller is only a link. Thus a caller cannot choose the trace, or make the apiserver record it.
//
// The metrics are the standard server metrics of go-grpc-middleware, and the open connections. The latency buckets
// start at 0.5 ms, because the scale tests of NVSentinel read a publish latency below 10 ms.
//
// The server is ready from the start of Serve to the start of the shutdown. The shutdown stops the background tasks,
// and then the server. One client that does not answer can block GracefulStop, so Stop closes all the connections
// after the stop timeout of 20 seconds. The termination grace period of the pod must be longer.
package grpcserver
