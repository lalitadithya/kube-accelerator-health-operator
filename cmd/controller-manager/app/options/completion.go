package options

import (
	"context"
	"os"
	"strings"

	tracingapi "k8s.io/component-base/tracing/api/v1"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// inClusterNamespaceFile holds the namespace of the pod. Kubernetes mounts it with the token of the service account of
// the pod.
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

// Complete sets the defaults of Options that depend on the flags and on the environment. It runs after cobra parses
// the flags. The lease of the leader election has the name of the controller, unless a flag sets it. In a pod, the
// lease is in the namespace of the pod, unless a flag sets it. The same applies to the resources of the validation
// tests of the lifecycle controller. Complete reads the file of --tracing-config-file.
func (o *Options) Complete(_ context.Context) (CompletedOptions, error) {
	if o == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	if o.LeaderElection.ResourceName == "" {
		o.LeaderElection.ResourceName = o.Controller()
	}

	if namespace, err := os.ReadFile(inClusterNamespaceFile); err == nil {
		podNamespace := strings.TrimSpace(string(namespace))

		if o.LeaderElection.ResourceNamespace == "" {
			o.LeaderElection.ResourceNamespace = podNamespace
		}

		if o.Lifecycle.TestNamespace == "" && o.Controller() == Lifecycle {
			o.Lifecycle.TestNamespace = podNamespace
		}
	}

	tracingConfig, err := tracing.ReadConfiguration(o.TracingConfigFile)
	if err != nil {
		return CompletedOptions{}, err
	}

	return CompletedOptions{
		completedOptions: &completedOptions{Options: o, Tracing: tracingConfig},
	}, nil
}
