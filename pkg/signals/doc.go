// Package signals turns the shutdown signals into a context.
//
// SIGTERM or SIGINT cancels the context. A second signal ends the program at once with the exit code 1. A second call
// of SetupSignalContext panics.
package signals
