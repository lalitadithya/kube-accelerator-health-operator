package options

import (
	"fmt"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
)

// defaultConcurrentReconciles is the default number of the passes that a controller runs at the same time.
const defaultConcurrentReconciles = 16

// addControllerFlags adds the flags of the client and of the concurrent passes of the controller name to fs.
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

// addEventFlag adds the flag of the limit of the `Normal` Events of the controller name to fs.
func addEventFlag(fs *pflag.FlagSet, name string, normalEventQPS *float32) {
	fs.Float32Var(
		normalEventQPS,
		name+"-normal-event-qps",
		*normalEventQPS,
		"Set the most Normal Events that the "+name+" controller writes each second.",
	)
}

// validateController checks the client and the concurrent passes of the controller name.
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

// validateEvents checks the `Normal` Event limit of the controller name, and that its client can send each Event.
func validateEvents(name string, client config.ClientConfiguration, normalEventQPS float32) []error {
	eventLimit := incidentevent.WarningLimit + normalEventQPS

	slowerThanEvents := client.QPS > 0 && client.QPS < eventLimit

	switch {
	case normalEventQPS < 0:
		return []error{fmt.Errorf("--%s-normal-event-qps must not be negative, got %v", name, normalEventQPS)}
	case slowerThanEvents:
		return []error{fmt.Errorf("--%s-qps must be at least the Event limit %v, got %v", name, eventLimit, client.QPS)}
	}

	return nil
}
