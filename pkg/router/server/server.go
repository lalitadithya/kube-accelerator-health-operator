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

// Server serves the gRPC services of the router on the configured listener.
type Server struct {
	grpcServer    *grpc.Server
	secureServing *SecureServingInfo
	stopTimeout   time.Duration
}

// RegisterService implements grpc.ServiceRegistrar, so that the services of
// the router register on the server before it runs.
func (s *Server) RegisterService(desc *grpc.ServiceDesc, impl any) {
	s.grpcServer.RegisterService(desc, impl)
}

// preparedServer is a private wrapper that enforces a call of PrepareRun()
// before Run can be invoked.
type preparedServer struct {
	*Server
}

// PrepareRun does what has to happen after the services are registered and
// before the server runs. Nothing has to happen yet.
func (s *Server) PrepareRun() preparedServer {
	return preparedServer{s}
}

// Run serves until ctx ends or the server fails, then shuts down in order. It
// returns nil after a clean shutdown.
func (s preparedServer) Run(ctx context.Context) error {
	logger := klog.FromContext(ctx)

	g, gCtx := errgroup.WithContext(ctx)

	backgroundCtx, stopBackground := context.WithCancel(gCtx)
	defer stopBackground()

	for _, task := range s.secureServing.Background {
		g.Go(func() error { return task(backgroundCtx) })
	}

	g.Go(func() error {
		logger.Info("gRPC server listening", "address", s.secureServing.Listener.Addr().String())

		// Serve returns nil once Stop or GracefulStop has run, or
		// ErrServerStopped when they ran first: the normal end of a shutdown,
		// not an error.
		if err := s.grpcServer.Serve(s.secureServing.Listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("gRPC server: %w", err)
		}

		return nil
	})

	g.Go(func() error {
		<-gCtx.Done()
		logger.Info("Shutting down", "cause", context.Cause(gCtx))

		// The background tasks end before the server stops.
		stopBackground()
		s.shutdown(ctx)

		return nil
	})

	return g.Wait()
}

// shutdown stops accepting, and lets requests in flight finish for a bounded
// time. GracefulStop waits for every open connection; one wedged client would
// otherwise block shutdown forever, so it is bounded. Stopping the server also
// closes the listener.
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
