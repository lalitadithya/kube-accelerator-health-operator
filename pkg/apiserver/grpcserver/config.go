package grpcserver

import (
	"context"
	"net"
	"slices"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/tap"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// stopTimeout is the longest wait for the requests in flight at the shutdown.
// NVSentinel: platform-connectors/pkg/central/role.go: stopTimeout
const stopTimeout = 20 * time.Second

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

// SecureServingInfo is the bound listener of the gRPC server, and the options that secure and tune its connections.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type SecureServingInfo struct {
	// Listener is the bound TCP listener of the gRPC server.
	Listener net.Listener

	// ServerOptions secure and tune the connections: the transport credentials, the keepalive and the buffer sizes.
	ServerOptions []grpc.ServerOption

	// Background holds the tasks that run until the shutdown starts; a task that returns an error stops the server.
	Background []func(ctx context.Context) error
}

// completedConfig holds the Config after Complete.
type completedConfig struct {
	*Config
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// completedConfig is private, so that a CompletedConfig comes only from Complete.
	*completedConfig
}

// Complete returns the Config as a CompletedConfig, which New needs.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{c}}
}

// New returns a Server for the configuration. The services register on it before it runs.
func (c completedConfig) New() *Server {
	RegisterMetrics()

	interceptors := []grpc.UnaryServerInterceptor{
		serverMetrics.UnaryServerInterceptor(),
		logCalls,
	}
	interceptors = append(interceptors, c.UnaryInterceptors...)

	options := append(
		slices.Clone(c.SecureServing.ServerOptions),
		grpc.ChainUnaryInterceptor(interceptors...),
		grpc.StatsHandler(connectionStats{}),
	)

	if c.InTapHandle != nil {
		options = append(options, grpc.InTapHandle(c.InTapHandle))
	}

	if c.TracerProvider != nil {
		tracingHandler := otelgrpc.NewServerHandler(
			otelgrpc.WithTracerProvider(c.TracerProvider),
			otelgrpc.WithPropagators(tracing.Propagator()),
			otelgrpc.WithPublicEndpoint(),
		)
		options = append(options, grpc.StatsHandler(tracingHandler))
	}

	return &Server{
		grpcServer:    grpc.NewServer(options...),
		secureServing: c.SecureServing,
		background:    slices.Clone(c.SecureServing.Background),
	}
}
