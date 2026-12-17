// Package server holds the gRPC server of the router: its listener, its
// connections and its run loop. It does for the router what
// k8s.io/apiserver/pkg/server does for kube-apiserver. The run loop ports the
// run loop of the deployment platform connector of NVSentinel.
package server

import (
	"context"
	"errors"
	"net"
	"slices"
	"time"

	"google.golang.org/grpc"
)

// defaultStopTimeout is the longest wait for the requests in flight at
// shutdown, so that one client that does not respond cannot block the
// shutdown. The termination grace period of the pod must be longer.
// NVSentinel: platform-connectors/pkg/central/role.go: stopTimeout
const defaultStopTimeout = 20 * time.Second

// Config is the configuration of a Server.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type Config struct {
	// SecureServing holds the listener and the options of its connections.
	// New returns an error when it is nil.
	SecureServing *SecureServingInfo

	// Background holds the tasks of the router that run with the server,
	// such as the controller manager. They run as the tasks of SecureServing
	// do.
	Background []func(ctx context.Context) error

	// Sinks holds the tasks that the services feed, such as the sender of the
	// history. They start with the server. Their context ends after the
	// server stops, so they get the work of the last requests. A task that
	// returns an error stops the server.
	Sinks []func(ctx context.Context) error

	// StopTimeout is the longest wait for the requests in flight at shutdown.
	StopTimeout time.Duration
}

// SecureServingInfo is the bound listener of the gRPC server, and the options
// that secure and tune its connections.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type SecureServingInfo struct {
	// Listener is the bound TCP listener of the gRPC server.
	Listener net.Listener

	// ServerOptions secure and tune the connections: the transport
	// credentials, the keepalive and the buffer sizes.
	ServerOptions []grpc.ServerOption

	// Background holds the tasks that run until the shutdown starts. The
	// shutdown cancels their context. A task that returns an error stops the
	// server. The certificate watcher is such a task.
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
	// Only this package can create the private pointer, so a CompletedConfig
	// comes from Complete.
	*completedConfig
}

// Complete sets the default of each field that has no value.
func (c *Config) Complete() CompletedConfig {
	if c.StopTimeout <= 0 {
		c.StopTimeout = defaultStopTimeout
	}

	return CompletedConfig{&completedConfig{c}}
}

// New returns a Server for the configuration. The services of the router
// register on it before it runs.
func (c completedConfig) New() (*Server, error) {
	if c.SecureServing == nil || c.SecureServing.Listener == nil {
		return nil, errors.New("server: SecureServing.Listener is required")
	}

	return &Server{
		grpcServer:    grpc.NewServer(c.SecureServing.ServerOptions...),
		secureServing: c.SecureServing,
		background:    append(slices.Clone(c.SecureServing.Background), c.Background...),
		sinks:         slices.Clone(c.Sinks),
		stopTimeout:   c.StopTimeout,
	}, nil
}
