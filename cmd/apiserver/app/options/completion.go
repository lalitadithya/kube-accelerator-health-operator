package options

import (
	"fmt"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentwebhook"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// Complete completes the generic options, reads the file of --tracing-config-file, and opens the path of the webhook.
func (s *ServerRunOptions) Complete() (CompletedOptions, error) {
	if err := s.GenericServerRunOptions.Complete(); err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to complete the generic server run options: %w", err)
	}

	tracingConfig, err := tracing.ReadConfiguration(s.TracingConfigFile)
	if err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to load --tracing-config-file: %w", err)
	}

	if s.IncidentWebhookEnabled {
		authorization := s.RecommendedOptions.Authorization
		authorization.AlwaysAllowPaths = append(authorization.AlwaysAllowPaths, incidentwebhook.Path)
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s, Tracing: tracingConfig},
	}, nil
}
