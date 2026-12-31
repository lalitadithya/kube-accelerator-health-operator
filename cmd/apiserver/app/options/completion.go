package options

import (
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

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
