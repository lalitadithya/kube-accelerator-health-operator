package options

import (
	"fmt"
	"os"
	"strings"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// Complete sets the defaults that depend on the flags and on the pod, and reads the file of --tracing-config-file.
func (o *Options) Complete() (CompletedOptions, error) {
	if o.LeaderElection.ResourceName == "" {
		o.LeaderElection.ResourceName = sharedtypes.ControllerManagerLease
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
