package server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"

	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/apiserver/pkg/server/healthz"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcserver"
)

// stopHook is the name of the pre-shutdown hook that stops the gRPC server.
const stopHook = "stop-grpc-server"

// Server is the apiserver: the generic API server, and the gRPC server of the incident service.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: WardleServer
type Server struct {
	// GenericAPIServer serves the API group, the webhook and the health endpoints.
	GenericAPIServer *genericapiserver.GenericAPIServer

	// GRPC serves the incident service.
	GRPC *grpcserver.Server
}

// PreparedServer is a Server after PrepareRun.
type PreparedServer struct {
	// generic is the generic server, for its pre-shutdown hook.
	generic *genericapiserver.GenericAPIServer
	// runAPIServer runs the generic server until its shutdown ends.
	runAPIServer func(ctx context.Context) error
	// runGRPC runs the gRPC server until its context ends.
	runGRPC func(ctx context.Context) error
}

// PrepareRun adds the readiness of the gRPC server to /readyz, and prepares the generic server and the gRPC server.
func (s *Server) PrepareRun() (PreparedServer, error) {
	grpcCheck := healthz.NamedCheck("grpc", func(*http.Request) error {
		return s.GRPC.ReadinessCheck()
	})

	if err := s.GenericAPIServer.AddReadyzChecks(grpcCheck); err != nil {
		return PreparedServer{}, fmt.Errorf("failed to add the readiness check of the gRPC server: %w", err)
	}

	return PreparedServer{
		generic:      s.GenericAPIServer,
		runAPIServer: s.GenericAPIServer.PrepareRun().RunWithContext,
		runGRPC:      s.GRPC.PrepareRun().Run,
	}, nil
}

// Run runs the gRPC server and the aggregated API server until ctx ends or the gRPC server fails, and then shuts down.
func (s PreparedServer) Run(ctx context.Context) error {
	apiCtx, fail := context.WithCancelCause(ctx)
	defer fail(nil)

	grpcCtx, stopGRPC := context.WithCancel(context.WithoutCancel(ctx))
	defer stopGRPC()

	grpcDone := make(chan error, 1)

	go func() {
		err := s.runGRPC(grpcCtx)
		if err != nil {
			err = fmt.Errorf("failed to run the gRPC server: %w", err)
			fail(err)
		}

		grpcDone <- err
	}()

	stop := sync.OnceValue(func() error {
		klog.FromContext(ctx).Info("Stopping the gRPC server")
		stopGRPC()

		return <-grpcDone
	})

	stopBeforeShutdown := func() error {
		_ = stop()

		return nil
	}

	if err := s.generic.AddPreShutdownHook(stopHook, stopBeforeShutdown); err != nil {
		return errors.Join(fmt.Errorf("failed to add the hook %s: %w", stopHook, err), stop())
	}

	if err := s.runAPIServer(apiCtx); err != nil {
		return errors.Join(fmt.Errorf("failed to run the generic API server: %w", err), stop())
	}

	return stop()
}
