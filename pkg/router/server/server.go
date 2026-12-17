package server

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

// Server serves the gRPC services of the router on the listener of its
// configuration.
type Server struct {
	grpcServer    *grpc.Server
	secureServing *SecureServingInfo
	// background holds the tasks of SecureServing and of the Config.
	background []func(ctx context.Context) error
	// sinks holds the tasks that the services feed. They stop after the
	// server.
	sinks       []func(ctx context.Context) error
	stopTimeout time.Duration
}

// RegisterService implements [grpc.ServiceRegistrar], so that the services of
// the router register on the server before it runs.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	s.grpcServer.RegisterService(desc, impl)
}

// preparedServer is a private wrapper. It makes sure that PrepareRun runs
// before Run.
type preparedServer struct {
	*Server
}

// PrepareRun does the work between the registration of the services and the
// start of the server. No work is necessary yet.
func (s *Server) PrepareRun() preparedServer {
	return preparedServer{s}
}

// Run serves until ctx ends or the server fails. Then it shuts down in order:
// the background tasks, the server, and then the sinks. It returns nil after a
// clean shutdown.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: serve
func (s preparedServer) Run(ctx context.Context) error {
	logger := klog.FromContext(ctx)

	g, gCtx := errgroup.WithContext(ctx)

	backgroundCtx, stopBackground := context.WithCancel(gCtx)
	defer stopBackground()

	for _, task := range s.background {
		g.Go(func() error { return task(backgroundCtx) })
	}

	// The requests feed the sinks, so the context of the sinks ends after the
	// server stops, not with ctx. The audit backend of kube-apiserver also
	// stops after the requests in flight.
	sinksCtx, stopSinks := context.WithCancel(context.WithoutCancel(ctx))
	defer stopSinks()

	for _, task := range s.sinks {
		g.Go(func() error { return task(sinksCtx) })
	}

	g.Go(func() error {
		logger.Info("gRPC server listening", "address", s.secureServing.Listener.Addr().String())

		// Serve returns nil after Stop or GracefulStop, or ErrServerStopped
		// when they ran first. Both are the normal end of a shutdown, not an
		// error.
		if err := s.grpcServer.Serve(s.secureServing.Listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("gRPC server: %w", err)
		}

		return nil
	})

	g.Go(func() error {
		<-gCtx.Done()
		logger.Info("Shutting down", "cause", context.Cause(gCtx))

		// The background tasks end before the server stops, and the sinks
		// after it.
		stopBackground()
		s.shutdown(ctx)
		stopSinks()

		return nil
	})

	return g.Wait()
}

// shutdown stops new connections, and gives the requests in flight a limited
// time to finish. GracefulStop waits for each open connection, so one client
// that does not respond can block it forever. After the timeout, Stop closes
// all the connections. Stop and GracefulStop also close the listener.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: shutdown
func (s preparedServer) shutdown(ctx context.Context) {
	done := make(chan struct{})

	go func() {
		s.grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(s.stopTimeout):
		klog.FromContext(ctx).Info("GracefulStop timed out, forcing Stop", "timeout", s.stopTimeout)
		s.grpcServer.Stop()
	}
}
