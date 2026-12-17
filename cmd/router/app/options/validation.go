package options

import (
	"errors"
	"fmt"
	"time"

	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	componentbasevalidation "k8s.io/component-base/config/validation"
)

// minIncidentTTL is the shortest --incident-ttl. A shorter TTL can delete an
// Incident before the stages act on it.
// NVSentinel: janitor/pkg/ttl/nodehealth.go: minIdleTime
const minIncidentTTL = time.Minute

// Validate checks the options and returns every error that it finds.
func (s CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, s.SecureServing.Validate()...)

	if s.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", s.KubeAPIQPS))
	}

	if s.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", s.KubeAPIBurst))
	}

	if s.IncidentTTL < minIncidentTTL {
		errs = append(errs, fmt.Errorf("--incident-ttl must be at least %s, got %s", minIncidentTTL, s.IncidentTTL))
	}

	errs = append(errs, s.validateHistory()...)

	return append(errs, s.validateLeaderElection()...)
}

// validateHistory checks the flags of the history, also when the history is
// off.
func (s CompletedOptions) validateHistory() []error {
	var errs []error

	history := s.History

	if history.QPS <= 0 {
		errs = append(errs, fmt.Errorf("--history-qps must be positive, got %v", history.QPS))
	}

	if history.Burst <= 0 {
		errs = append(errs, fmt.Errorf("--history-burst must be positive, got %d", history.Burst))
	}

	if history.Workers <= 0 {
		errs = append(errs, fmt.Errorf("--history-workers must be positive, got %d", history.Workers))
	}

	if history.QueueSize <= 0 || history.QueueSize < history.Workers {
		errs = append(errs, fmt.Errorf("--history-queue-size must be positive and at least --history-workers (%d), "+
			"so that each worker has a place in the queue, got %d", history.Workers, history.QueueSize))
	}

	if history.Timeout <= 0 {
		errs = append(errs, fmt.Errorf("--history-timeout must be positive, got %s", history.Timeout))
	}

	if history.CacheSize <= 0 {
		errs = append(errs, fmt.Errorf("--history-cache-size must be positive, got %d", history.CacheSize))
	}

	return errs
}

// validateLeaderElection checks the leader election as the core components do.
// Outside a pod, nothing sets the namespace of the lease.
func (s CompletedOptions) validateLeaderElection() []error {
	if !s.LeaderElection.LeaderElect {
		return nil
	}

	var errs []error

	leaderElection := s.LeaderElection
	if leaderElection.ResourceNamespace == "" {
		errs = append(errs, errors.New("--leader-elect-resource-namespace is required outside a pod, "+
			"unless --leader-elect=false"))
		leaderElection.ResourceNamespace = "reported"
	}

	for _, err := range componentbasevalidation.ValidateLeaderElectionConfiguration(&leaderElection,
		field.NewPath("leaderElection")) {
		errs = append(errs, err)
	}

	if leaderElection.ResourceLock != resourcelock.LeasesResourceLock {
		errs = append(errs, fmt.Errorf("--leader-elect-resource-lock must be %s, got %q",
			resourcelock.LeasesResourceLock, leaderElection.ResourceLock))
	}

	return errs
}
