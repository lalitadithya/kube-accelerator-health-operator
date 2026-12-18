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
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/registry/incidentreport"
)

// stopHook is the name of the pre-shutdown hook that stops the gRPC server.
const stopHook = "stop-grpc-server"

// Server is the apiserver: the aggregated API server, and the gRPC server of the incident service, in one process.
// Each replica serves both. New sets the generic server and the storage of the reports. The command then sets the
// gRPC server, because the history of the incident service writes to the storage of the reports.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/apiserver/apiserver.go: WardleServer
type Server struct {
	GenericAPIServer *genericapiserver.GenericAPIServer

	// Reports is the storage of the IncidentReports. The history of the incident service writes to it in process.
	Reports *incidentreport.REST

	// GRPC serves the incident service.
	GRPC *grpcserver.Server
}

// PreparedServer is a Server after PrepareRun.
type PreparedServer struct {
	generic      *genericapiserver.GenericAPIServer
	runAPIServer func(ctx context.Context) error
	runGRPC      func(ctx context.Context) error
}

// PrepareRun adds the readiness of the gRPC server to /readyz, next to the readiness of the storages. Then it
// prepares the generic server and the gRPC server.
func (s *Server) PrepareRun() (PreparedServer, error) {
	if s.GRPC == nil {
		return PreparedServer{}, errors.New("the apiserver needs a gRPC server")
	}

	if err := s.GenericAPIServer.AddReadyzChecks(healthz.NamedCheck("grpc", func(*http.Request) error {
		return s.GRPC.ReadinessCheck()
	})); err != nil {
		return PreparedServer{}, fmt.Errorf("failed to add the readiness check of the gRPC server: %w", err)
	}

	return PreparedServer{
		generic:      s.GenericAPIServer,
		runAPIServer: s.GenericAPIServer.PrepareRun().RunWithContext,
		runGRPC:      s.GRPC.PrepareRun().Run,
	}, nil
}

// Run runs the gRPC server and the aggregated API server until ctx ends, or until the gRPC server fails. The shutdown
// then has one path, in this order:
//
//  1. /readyz fails at once. The aggregated API server serves for --shutdown-delay-duration more, and its pre-shutdown
//     hook runs.
//  2. The hook stops the gRPC server: the requests in flight get up to 20 seconds. Then the history drops its queue.
//  3. The aggregated API server stops: it waits for its requests in flight, and closes the storages.
//
// Thus the history writes the reports of the last gRPC requests before the storages close. Run returns nil after a
// clean shutdown, or the errors of the parts that failed.
func (s PreparedServer) Run(ctx context.Context) error {
	// A failure of the gRPC server ends apiCtx, so the shutdown of the aggregated API server starts.
	apiCtx, fail := context.WithCancelCause(ctx)
	defer fail(nil)

	// The gRPC server stops in the hook, not at the end of ctx.
	grpcCtx, stopGRPC := context.WithCancel(context.WithoutCancel(ctx))
	defer stopGRPC()

	grpcDone := make(chan error, 1)

	go func() {
		err := s.runGRPC(grpcCtx)
		if err != nil {
			fail(err)
		}

		grpcDone <- err
	}()

	stop := sync.OnceValue(func() error {
		klog.FromContext(ctx).Info("Stopping the gRPC server")
		stopGRPC()

		return <-grpcDone
	})

	// The hook returns nil: an error of a hook makes the generic server stop at once, with no wait for its requests in
	// flight. Run returns the error of the gRPC server.
	if err := s.generic.AddPreShutdownHook(stopHook, func() error {
		_ = stop()
		return nil
	}); err != nil {
		return errors.Join(fmt.Errorf("failed to add the hook %s: %w", stopHook, err), stop())
	}

	// The hook does not run when the generic server fails before its shutdown. Then stop stops the gRPC server here.
	err := s.runAPIServer(apiCtx)

	return errors.Join(err, stop())
}
