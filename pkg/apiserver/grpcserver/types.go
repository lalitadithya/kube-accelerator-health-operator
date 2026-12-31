package grpcserver

import (
	"context"
	"net"
	"time"

	"google.golang.org/grpc"
)

// The log verbosities of the line of a call.
const (
	// failedCallVerbosity is the verbosity of the line of a call that fails.
	failedCallVerbosity = 2
	// callVerbosity is the verbosity of the line of a call that succeeds.
	callVerbosity = 4
)

// stopTimeout is the longest wait for the requests in flight at the shutdown.
// NVSentinel: platform-connectors/pkg/central/role.go: stopTimeout
const stopTimeout = 20 * time.Second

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

// CompletedConfig is the Config after Complete.
type CompletedConfig struct {
	// completedConfig is private, so that a CompletedConfig comes only from Complete.
	*completedConfig
}
