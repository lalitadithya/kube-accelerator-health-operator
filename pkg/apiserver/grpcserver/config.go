package grpcserver

import (
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/tap"
)

// Config is the configuration of a Server.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type Config struct {
	// SecureServing holds the listener and the options of its connections.
	SecureServing *SecureServingInfo

	// InTapHandle decides on each call before gRPC reads its request, or is nil for no decision.
	InTapHandle tap.ServerInHandle

	// UnaryInterceptors run in order before the handler of each request, after the metrics and the log of the calls.
	UnaryInterceptors []grpc.UnaryServerInterceptor

	// TracerProvider starts the span of each call, before the interceptors. Nil starts no span.
	TracerProvider trace.TracerProvider
}

// Complete returns the Config as a CompletedConfig, which New needs.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{c}}
}
