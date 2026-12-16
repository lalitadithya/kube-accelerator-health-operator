// Package signals turns the shutdown signals into a context. It ports
// SetupSignalContext of k8s.io/apiserver/pkg/server, without the dependencies
// of the API server.
package signals

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

var onlyOneSignalHandler = make(chan struct{})

var shutdownSignals = []os.Signal{os.Interrupt, syscall.SIGTERM}

// SetupSignalContext returns a context that SIGTERM or SIGINT cancels. A
// second signal ends the program with the exit code 1. Call it only once: a
// second call panics.
func SetupSignalContext() context.Context {
	close(onlyOneSignalHandler)

	shutdownHandler := make(chan os.Signal, 2)

	ctx, cancel := context.WithCancel(context.Background())

	signal.Notify(shutdownHandler, shutdownSignals...)

	go func() {
		<-shutdownHandler
		cancel()
		<-shutdownHandler
		os.Exit(1) // The second signal ends the program at once.
	}()

	return ctx
}
