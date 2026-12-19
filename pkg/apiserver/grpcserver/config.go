// Package grpcserver holds the gRPC server of the apiserver: its listener, its connections and its run loop. It does
// for the gRPC API what k8s.io/apiserver/pkg/server does for the HTTP API. The run loop ports the run loop of the
// deployment platform connector of NVSentinel.
package grpcserver

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"google.golang.org/grpc"
)

// defaultStopTimeout is the longest wait for the requests in flight at shutdown, so that one client that does not
// respond cannot block the shutdown. The termination grace period of the pod must be longer.
// NVSentinel: platform-connectors/pkg/central/role.go: stopTimeout
const defaultStopTimeout = 20 * time.Second

// Config is the configuration of a Server.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type Config struct {
	// SecureServing holds the listener and the options of its connections. New returns an error when it is nil.
	SecureServing *SecureServingInfo

	// StopTimeout is the longest wait for the requests in flight at shutdown.
	StopTimeout time.Duration

	// UnaryInterceptors run in order before the handler of each unary request, for example the authentication of the
	// caller.
	UnaryInterceptors []grpc.UnaryServerInterceptor
}

// SecureServingInfo is the bound listener of the gRPC server, and the options that secure and tune its connections.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type SecureServingInfo struct {
	// Listener is the bound TCP listener of the gRPC server.
	Listener net.Listener

	// ServerOptions secure and tune the connections: the transport credentials, the keepalive and the buffer sizes.
	ServerOptions []grpc.ServerOption

	// Background holds the tasks that run until the shutdown starts. The shutdown cancels their context. A task that
	// returns an error stops the server. The certificate watcher is such a task.
	Background []func(ctx context.Context) error
}

// NewConfig returns a Config with the default values.
func NewConfig() *Config {
	return &Config{
		StopTimeout: defaultStopTimeout,
	}
}

type completedConfig struct {
	*Config
}

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// Only this package can create the private pointer, so a CompletedConfig comes from Complete.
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

	options := slices.Clone(c.SecureServing.ServerOptions)
	if len(c.UnaryInterceptors) > 0 {
		options = append(options, grpc.ChainUnaryInterceptor(c.UnaryInterceptors...))
	}

	return &Server{
		grpcServer:    grpc.NewServer(options...),
		secureServing: c.SecureServing,
		background:    slices.Clone(c.SecureServing.Background),
		stopTimeout:   c.StopTimeout,
	}, nil
}
