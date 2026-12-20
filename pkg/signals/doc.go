// Package signals turns the shutdown signals into a context. It ports SetupSignalContext of
// k8s.io/apiserver/pkg/server, with no dependency on the API server.
//
// SIGTERM or SIGINT cancels the context. A second signal ends the program at once with the exit code 1. A second call
// of SetupSignalContext panics.
package signals
