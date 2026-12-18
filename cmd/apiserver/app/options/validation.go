package options

import (
	"errors"
)

// Validate checks the options and returns every error that it finds.
// Kubernetes: staging/src/k8s.io/sample-apiserver/pkg/cmd/server/start.go: WardleServerOptions.Validate
func (s CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, s.GenericServerRunOptions.Validate()...)
	errs = append(errs, s.RecommendedOptions.Validate()...)

	// Priority and fairness needs a client of the configuration of the
	// cluster, which the apiserver does not have.
	if s.RecommendedOptions.Features.EnablePriorityAndFairness {
		errs = append(errs, errors.New("--enable-priority-and-fairness must be false: the kube-apiserver applies "+
			"priority and fairness before it sends a request to the apiserver"))
	}

	return errs
}
