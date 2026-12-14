// Package server is the gRPC server of the router: its listener, its
// connections and its run loop. It plays the part that
// k8s.io/apiserver/pkg/server plays for kube-apiserver. Its run loop is the
// one of the deployment platform connector of NVSentinel.
package server

import (
	"context"
	"errors"
	"net"
	"time"

	"google.golang.org/grpc"
)

// defaultStopTimeout bounds the wait for requests in flight at shutdown, so
// one unresponsive client cannot block it. A chart sizes the termination grace
// period of the pod from it.
const defaultStopTimeout = 20 * time.Second

// Config is the configuration of a Server.
type Config struct {
	// SecureServing is the listener and what secures its connections. It is
	// required.
	SecureServing *SecureServingInfo

	// StopTimeout bounds the wait for requests in flight at shutdown.
	StopTimeout time.Duration
}

// SecureServingInfo is the bound listener of the gRPC server, and the options
// that secure and tune its connections.
type SecureServingInfo struct {
	// Listener is the bound TCP listener of the gRPC server.
	Listener net.Listener

	// ServerOptions secure and tune the connections: transport credentials,
	// keepalive and buffer sizes.
	ServerOptions []grpc.ServerOption

	// Background tasks run until shutdown begins, when their context ends; one
	// that returns an error stops the server. The certificate watcher is one.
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

// CompletedConfig is a Config that Complete has filled in.
type CompletedConfig struct {
	// Embed a private pointer that cannot be instantiated outside of this package.
	*completedConfig
}

// Complete fills in the fields that are not set.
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
		stopTimeout:   c.StopTimeout,
	}, nil
}
