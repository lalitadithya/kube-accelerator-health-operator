package app

import (
	"context"
	"errors"
	"fmt"
	"sync"

	genericapiserver "k8s.io/apiserver/pkg/server"
	"k8s.io/klog/v2"
)

// preparedServers are the Servers after PrepareRun.
type preparedServers struct {
	// generic is the generic server, for its pre-shutdown hook.
	generic *genericapiserver.GenericAPIServer
	// runAPIServer runs the generic server until its shutdown ends.
	runAPIServer func(ctx context.Context) error
	// runGRPC runs the gRPC server until its context ends.
	runGRPC func(ctx context.Context) error
}

// Run runs the gRPC server and the aggregated API server until ctx ends or the gRPC server fails, and then shuts down.
func (s preparedServers) Run(ctx context.Context) error {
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

	if err := s.generic.AddPreShutdownHook(grpcStopHook, stopBeforeShutdown); err != nil {
		return errors.Join(fmt.Errorf("failed to add the hook %s: %w", grpcStopHook, err), stop())
	}

	if err := s.runAPIServer(apiCtx); err != nil {
		return errors.Join(fmt.Errorf("failed to run the generic API server: %w", err), stop())
	}

	return stop()
}
