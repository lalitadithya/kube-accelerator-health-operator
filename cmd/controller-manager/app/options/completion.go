package options

import (
	"fmt"
	"os"
	"strings"

	tracingapi "k8s.io/component-base/tracing/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// inClusterNamespaceFile holds the namespace of the pod, next to the token of the service account of the pod.
const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// completedOptions is a private wrapper. It makes sure that Complete runs before Run.
type completedOptions struct {
	*Options

	// Tracing is the configuration of --tracing-config-file, or nil with no file.
	Tracing *tracingapi.TracingConfiguration
}

// CompletedOptions is the Options after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions comes from Complete.
	*completedOptions
}

// Complete sets the defaults that depend on the flags and on the pod, and reads the file of --tracing-config-file.
func (o *Options) Complete() (CompletedOptions, error) {
	if o.LeaderElection.ResourceName == "" {
		o.LeaderElection.ResourceName = LeaseName
	}

	if namespace, err := os.ReadFile(inClusterNamespaceFile); err == nil {
		o.completeNamespaces(strings.TrimSpace(string(namespace)))
	}

	tracingConfig, err := tracing.ReadConfiguration(o.TracingConfigFile)
	if err != nil {
		return CompletedOptions{}, fmt.Errorf("failed to load --tracing-config-file: %w", err)
	}

	return CompletedOptions{
		completedOptions: &completedOptions{Options: o, Tracing: tracingConfig},
	}, nil
}

// completeNamespaces sets podNamespace in each empty namespace: lease, ServiceAccounts, tests, logs, DrainRequests.
func (o *Options) completeNamespaces(podNamespace string) {
	namespaces := []*string{
		&o.LeaderElection.ResourceNamespace,
		&o.ServiceAccountNamespace,
		&o.Validation.TestNamespace,
		&o.LogCollector.Namespace,
		&o.Drainer.Namespace,
	}

	for _, namespace := range namespaces {
		if *namespace == "" {
			*namespace = podNamespace
		}
	}
}
