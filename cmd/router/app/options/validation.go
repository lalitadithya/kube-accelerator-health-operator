package options

import (
	"fmt"
)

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

	return errs
}
