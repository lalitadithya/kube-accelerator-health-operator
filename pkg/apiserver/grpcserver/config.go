package grpcserver

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// defaultStopTimeout is the longest wait for the requests in flight at the shutdown.
// NVSentinel: platform-connectors/pkg/central/role.go: stopTimeout
const defaultStopTimeout = 20 * time.Second

// Config is the configuration of a Server.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type Config struct {
	// SecureServing holds the listener and the options of its connections. New returns an error when it is nil.
	SecureServing *SecureServingInfo

	// StopTimeout is the longest wait for the requests in flight at shutdown.
	StopTimeout time.Duration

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

// NewConfig returns a Config with the default values.
func NewConfig() *Config {
	return &Config{
		StopTimeout: defaultStopTimeout,
	}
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

// Complete sets the default of each field that has no value.
func (c *Config) Complete() CompletedConfig {
	if c.StopTimeout <= 0 {
		c.StopTimeout = defaultStopTimeout
	}

	return CompletedConfig{&completedConfig{c}}
}

// New returns a Server for the configuration. The services register on it before it runs.
func (c completedConfig) New() (*Server, error) {
	if c.SecureServing == nil || c.SecureServing.Listener == nil {
		return nil, errors.New("grpcserver: SecureServing.Listener is required")
	}

	RegisterMetrics()

	interceptors := append([]grpc.UnaryServerInterceptor{serverMetrics.UnaryServerInterceptor(), logCalls},
		c.UnaryInterceptors...)
	options := append(slices.Clone(c.SecureServing.ServerOptions), grpc.ChainUnaryInterceptor(interceptors...),
		grpc.StatsHandler(connectionStats{}))

	if c.TracerProvider != nil {
		options = append(options, grpc.StatsHandler(otelgrpc.NewServerHandler(
			otelgrpc.WithTracerProvider(c.TracerProvider), otelgrpc.WithPropagators(tracing.Propagator()),
			otelgrpc.WithPublicEndpoint())))
	}

	return &Server{
		grpcServer:    grpc.NewServer(options...),
		secureServing: c.SecureServing,
		background:    slices.Clone(c.SecureServing.Background),
		stopTimeout:   c.StopTimeout,
	}, nil
}
