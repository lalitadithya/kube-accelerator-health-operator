package options

import (
	"context"
	"os"
	"strings"

	tracingapi "k8s.io/component-base/tracing/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// inClusterNamespaceFile holds the namespace of the pod, next to the token of the service account of the pod.
const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// completedOptions is a private wrapper, so that Complete runs before Run.
type completedOptions struct {
	*ServerRunOptions

	// Tracing is the configuration of --tracing-config-file, or nil with no file.
	Tracing *tracingapi.TracingConfiguration
}

// CompletedOptions is the ServerRunOptions after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions comes from Complete.
	*completedOptions
}

// Complete sets the defaults that depend on the flags and on the pod, and reads the file of --tracing-config-file.
func (s *ServerRunOptions) Complete(_ context.Context) (CompletedOptions, error) {
	if s == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	if err := s.GenericServerRunOptions.Complete(); err != nil {
		return CompletedOptions{}, err
	}

	if namespace, err := os.ReadFile(inClusterNamespaceFile); err == nil && s.CircuitBreakerNamespace == "" {
		s.CircuitBreakerNamespace = strings.TrimSpace(string(namespace))
	}

	tracingConfig, err := tracing.ReadConfiguration(s.TracingConfigFile)
	if err != nil {
		return CompletedOptions{}, err
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s, Tracing: tracingConfig},
	}, nil
}
