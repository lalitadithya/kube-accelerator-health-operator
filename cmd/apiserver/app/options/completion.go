package options

import (
	"fmt"

	tracingapi "k8s.io/component-base/tracing/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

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

// Complete completes the generic options, and reads the file of --tracing-config-file.
func (s *ServerRunOptions) Complete() (CompletedOptions, error) {
	if err := s.GenericServerRunOptions.Complete(); err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to complete the generic server run options: %w", err)
	}

	tracingConfig, err := tracing.ReadConfiguration(s.TracingConfigFile)
	if err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to load --tracing-config-file: %w", err)
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s, Tracing: tracingConfig},
	}, nil
}
