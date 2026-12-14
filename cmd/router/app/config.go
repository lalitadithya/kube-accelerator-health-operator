package app

import (
	"context"
	"fmt"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/apis/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/router/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/router/server"
)

// Config is the configuration of the router.
type Config struct {
	Options options.CompletedOptions

	Server *server.Config

	// Client writes the Incidents.
	Client client.Client
}

type completedConfig struct {
	Options options.CompletedOptions

	Server server.CompletedConfig

	Client client.Client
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

		Client: c.Client,
	}}, nil
}

// NewConfig creates all the resources for running the router, but runs none
// of them. It binds the listener, loads the TLS certificate, and creates the
// client of the API server.
func NewConfig(ctx context.Context, opts options.CompletedOptions) (*Config, error) {
	c := &Config{
		Options: opts,
		Server:  server.NewConfig(),
	}

	if err := opts.SecureServing.ApplyTo(ctx, &c.Server.SecureServing); err != nil {
		return nil, err
	}

	restConfig, err := restConfig(opts.Kubeconfig)
	if err != nil {
		return nil, err
	}

	restConfig.QPS = opts.KubeAPIQPS
	restConfig.Burst = opts.KubeAPIBurst
	restConfig = rest.AddUserAgent(restConfig, "router")

	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		return nil, fmt.Errorf("failed to add the API types to the scheme: %w", err)
	}

	c.Client, err = client.New(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		return nil, fmt.Errorf("failed to create the client of the API server: %w", err)
	}

	return c, nil
}

// restConfig returns the configuration of the client of the API server: the
// in-cluster configuration, or the kubeconfig file when one is given. It never
// falls back to the default kubeconfig of the user.
func restConfig(kubeconfig string) (*rest.Config, error) {
	if kubeconfig == "" {
		config, err := rest.InClusterConfig()
		if err != nil {
			return nil, fmt.Errorf("failed to load the in-cluster configuration; set --kubeconfig outside a cluster: %w", err)
		}

		return config, nil
	}

	config, err := clientcmd.BuildConfigFromFlags("", kubeconfig)
	if err != nil {
		return nil, fmt.Errorf("failed to load kubeconfig %s: %w", kubeconfig, err)
	}

	return config, nil
}
