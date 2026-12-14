package app

import (
	"context"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
)

// Config is the configuration of the router.
type Config struct {
	Options options.CompletedOptions

	Server *server.Config
}

type completedConfig struct {
	Options options.CompletedOptions

	Server server.CompletedConfig
}

// CompletedConfig is a Config that Complete has filled in.
type CompletedConfig struct {
	// Embed a private pointer that cannot be instantiated outside of this package.
	*completedConfig
}

// Complete fills in the fields that are not set.
func (c *Config) Complete() (CompletedConfig, error) {
	return CompletedConfig{&completedConfig{
		Options: c.Options,

		Server: c.Server.Complete(),
	}}, nil
}

// NewConfig creates all the resources for running the router, but runs none
// of them. It binds the listener and loads the TLS certificate.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	c := &Config{
		Options: opts,
		Server:  server.NewConfig(),
	}

	if err := opts.SecureServing.ApplyTo(ctx, &c.Server.SecureServing); err != nil {
		return nil, err
	}

	return c, nil
}
