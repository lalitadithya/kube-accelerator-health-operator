package options

import (
	"fmt"
)

// Validate checks ServerRunOptions and return a slice of found errs.
func (s CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, s.SecureServing.Validate()...)

	if s.KubeAPIQPS <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-qps must be positive, got %v", s.KubeAPIQPS))
	}

	if s.KubeAPIBurst <= 0 {
		errs = append(errs, fmt.Errorf("--kube-api-burst must be positive, got %d", s.KubeAPIBurst))
	}

	return errs
}
