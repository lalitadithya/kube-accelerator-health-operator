package options

import (
	"context"
	"os"
	"strings"
)

// inClusterNamespaceFile holds the namespace of the pod. Kubernetes mounts it
// with the token of the service account of the pod.
const inClusterNamespaceFile = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"

// completedOptions is a private wrapper. It makes sure that Complete runs
// before Run.
type completedOptions struct {
	*ServerRunOptions
}

// CompletedOptions is the ServerRunOptions after Complete.
type CompletedOptions struct {
	// Only this package can create the private pointer, so a CompletedOptions
	// comes from Complete.
	*completedOptions
}

// Complete sets the defaults of ServerRunOptions that depend on the
// environment. It runs after cobra parses the flags. In a pod, the lease of
// the leader election is in the namespace of the pod, unless a flag sets it.
func (s *ServerRunOptions) Complete(_ context.Context) (CompletedOptions, error) {
	if s == nil {
		return CompletedOptions{completedOptions: &completedOptions{}}, nil
	}

	if s.LeaderElection.ResourceNamespace == "" {
		if namespace, err := os.ReadFile(inClusterNamespaceFile); err == nil {
			s.LeaderElection.ResourceNamespace = strings.TrimSpace(string(namespace))
		}
	}

	return CompletedOptions{
		completedOptions: &completedOptions{ServerRunOptions: s},
	}, nil
}
