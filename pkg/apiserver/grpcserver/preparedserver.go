package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	"k8s.io/klog/v2"
)

// preparedServer is a private wrapper. It makes sure that PrepareRun runs before Run.
type preparedServer struct {
	*Server
}

// Run serves until ctx ends or the server fails, and then shuts down; it returns nil after a clean shutdown.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: serve
func (s preparedServer) Run(ctx context.Context) error {
	logger := klog.FromContext(ctx)

	group, groupCtx := errgroup.WithContext(ctx)

	backgroundCtx, stopBackground := context.WithCancel(groupCtx)
	defer stopBackground()

	for _, task := range s.background {
		group.Go(func() error { return task(backgroundCtx) })
	}

	group.Go(func() error {
		logger.Info("gRPC server listening", "address", s.secureServing.Listener.Addr().String())

		s.serving.Store(true)
		defer s.serving.Store(false)

		err := s.grpcServer.Serve(s.secureServing.Listener)
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			return fmt.Errorf("failed to serve the gRPC API: %w", err)
		}

		return nil
	})

	group.Go(func() error {
		<-groupCtx.Done()
		logger.Info("Shutting down the gRPC server", "cause", context.Cause(groupCtx))

		s.serving.Store(false)
		stopBackground()
		s.shutdown(ctx)

		return nil
	})

	if err := group.Wait(); err != nil {
		return fmt.Errorf("failed to run the gRPC server: %w", err)
	}

	return nil
}

// shutdown stops new connections, gives the requests in flight the stop timeout, and then closes all the connections.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: shutdown
func (s preparedServer) shutdown(ctx context.Context) {
	done := make(chan struct{})

	go func() {
		s.grpcServer.GracefulStop()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(stopTimeout):
		klog.FromContext(ctx).Info("GracefulStop timed out, forcing Stop", "timeout", stopTimeout)
		s.grpcServer.Stop()
	}
}
