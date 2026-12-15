package options

import (
	"context"
	"os"
	"strings"
)

// inClusterNamespaceFile holds the namespace of the pod. Kubernetes mounts it
// with the token of the service account of the pod.
const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// completedOptions is a private wrapper that enforces a call of Complete() before Run can be invoked.
type completedOptions struct {
	*Options
}

// CompletedOptions is an Options that Complete has filled in.
type CompletedOptions struct {
	// Embed a private pointer that cannot be instantiated outside of this package.
	*completedOptions
}

// Complete sets the defaults of Options that depend on the environment. It is
// called after the flags are parsed. In a pod, the lease of the leader
// election is in the namespace of the pod, unless a flag sets it.
func (o *Options) Complete(_ context.Context) (CompletedOptions, error) {
	if o == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	if o.LeaderElection.ResourceNamespace == "" {
		if namespace, err := os.ReadFile(inClusterNamespaceFile); err == nil {
			o.LeaderElection.ResourceNamespace = strings.TrimSpace(string(namespace))
		}
	}

	return CompletedOptions{
		completedOptions: &completedOptions{Options: o},
	}, nil
}
