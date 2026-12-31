package options

import (
	"fmt"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
)

// addControllerFlags adds the flags of the client and of the concurrent reconciles of the controller name to fs.
func addControllerFlags(fs *pflag.FlagSet, name string, client *config.ClientConfiguration, concurrentReconciles *int) {
	fs.Float32Var(&client.QPS, name+"-qps", client.QPS, "Set the QPS of the "+name+" controller.")
	fs.IntVar(&client.Burst, name+"-burst", client.Burst, "Set the burst of the "+name+" controller.")

	if concurrentReconciles != nil {
		fs.IntVar(
			concurrentReconciles,
			name+"-concurrent-reconciles",
			*concurrentReconciles,
			"Set the number of reconciles that the "+name+" controller runs at the same time.",
		)
	}
}

// validateController checks the client and the concurrent reconciles of the controller name.
func validateController(name string, client config.ClientConfiguration, concurrentReconciles *int) []error {
	var errs []error

	if client.QPS <= 0 {
		errs = append(errs, fmt.Errorf("--%s-qps must be positive, got %v", name, client.QPS))
	}

	if client.Burst <= 0 {
		errs = append(errs, fmt.Errorf("--%s-burst must be positive, got %d", name, client.Burst))
	}

	if concurrentReconciles != nil && *concurrentReconciles < 1 {
		errs = append(errs, fmt.Errorf("--%s-concurrent-reconciles must be at least 1, got %d", name, *concurrentReconciles))
	}

	return errs
}
