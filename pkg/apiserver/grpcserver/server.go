package grpcserver

import (
	"context"
	"fmt"
	"sync/atomic"

	"google.golang.org/grpc"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// errNotServing is the error of the readiness check while the server does not serve.
var errNotServing = fmt.Errorf("the gRPC server does not serve: %w", sharederrors.ErrNotReady)

// Server serves the gRPC services of the apiserver on the listener of its configuration.
type Server struct {
	// grpcServer serves the registered services.
	grpcServer *grpc.Server
	// secureServing holds the listener of the server.
	secureServing *SecureServingInfo
	// background holds the tasks of SecureServing.
	background []func(ctx context.Context) error

	// serving is true from the start of Serve to the start of the shutdown.
	serving atomic.Bool
}

// RegisterService implements [grpc.ServiceRegistrar], so that the services register on the server before it runs.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	s.grpcServer.RegisterService(desc, impl)
}

// ReadinessCheck returns nil while the server serves, and an error before it serves and after its shutdown starts.
func (s *Server) ReadinessCheck() error {
	if !s.serving.Load() {
		return errNotServing
	}

	return nil
}

// PrepareRun sets the metrics of each method of the services to zero, after the registration of the services.
func (s *Server) PrepareRun() preparedServer {
	serverMetrics.InitializeMetrics(s.grpcServer)

	return preparedServer{s}
}
