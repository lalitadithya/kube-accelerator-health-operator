package signals

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// onlyOneSignalHandler closes at the first call of SetupSignalContext, so that a second call panics.
var onlyOneSignalHandler = make(chan struct{})

// shutdownSignals are the signals that cancel the context.
var shutdownSignals = []os.Signal{os.Interrupt, syscall.SIGTERM}

// SetupSignalContext returns a context that SIGTERM or SIGINT cancels, and ends the program at a second signal.
func SetupSignalContext() context.Context {
	close(onlyOneSignalHandler)

	shutdownHandler := make(chan os.Signal, 2)

	ctx, cancel := context.WithCancel(context.Background())

	signal.Notify(shutdownHandler, shutdownSignals...)

	go func() {
		<-shutdownHandler
		cancel()
		<-shutdownHandler
		os.Exit(1)
	}()

	return ctx
}
