// Package options holds the flags and the options of the gRPC server of the apiserver, as
// k8s.io/apiserver/pkg/server/options does for the kube-apiserver.
//
// The listener flags have the names of the flags of the secure port of the kube-apiserver, with the prefix grpc-. The
// gRPC API always serves TLS, because the token of a plugin crosses the pod network. The TLS options have no flags: the
// gRPC API serves the certificate and the TLS settings of the secure port, so the apiserver has one certificate for all
// its ports.
//
// The certificate loads at the start, so a bad certificate stops the start. A certificate watcher loads the files again
// when they change. The handshakes use the last pair that parsed, so a rotation in steps does not stop them.
//
// A connection has a maximum age, so that a rollout spreads the plugins over the new replicas. The two buffers of a
// connection set most of the memory that each connected plugin costs. The defaults are those of the deployment
// platform connector of NVSentinel.
package options
