package options

import (
	"fmt"
	"time"

	"github.com/spf13/pflag"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/config"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/incidentevent"
)

// DrainerControllerOptions holds the options of the drainer.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions
type DrainerControllerOptions struct {
	*config.DrainerControllerConfiguration
}

// newDrainerControllerOptions returns the defaults: 500 QPS, an eviction timeout of 60s and a NotReady limit of 5m.
// NVSentinel: docs/requirements/scale-test-report.md: QPS
// NVSentinel: distros/kubernetes/nvsentinel/charts/node-drainer/values.yaml: evictionTimeoutInSeconds
// NVSentinel: node-drainer/pkg/config/config.go: setTimeoutDefaults
func newDrainerControllerOptions() *DrainerControllerOptions {
	return &DrainerControllerOptions{
		DrainerControllerConfiguration: &config.DrainerControllerConfiguration{
			Client:               config.ClientConfiguration{QPS: 500, Burst: 1000},
			ConcurrentReconciles: defaultConcurrentReconciles,
			NormalEventQPS:       incidentevent.DefaultNormalLimit,
			EvictionTimeout:      60 * time.Second,
			NotReadyTimeout:      5 * time.Minute,
		},
	}
}

// AddFlags adds the flags of the drainer to fs.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.AddFlags
func (o *DrainerControllerOptions) AddFlags(fs *pflag.FlagSet) {
	addControllerFlags(fs, Drainer, &o.Client, &o.ConcurrentReconciles)
	addEventFlag(fs, Drainer, &o.NormalEventQPS)
	fs.StringVar(&o.DeviceConfig, "device-config", o.DeviceConfig, "Set the YAML file of the DeviceConfiguration.")
	fs.StringVar(
		&o.Namespace,
		"drain-request-namespace",
		o.Namespace,
		"Set the namespace of the DrainRequests; in a pod, the default is the namespace of the pod.",
	)
	fs.DurationVar(
		&o.EvictionTimeout,
		Drainer+"-eviction-timeout",
		o.EvictionTimeout,
		"Set the grace period of an eviction, and the time after it until the drainer force-deletes the pod.",
	)
	fs.DurationVar(
		&o.NotReadyTimeout,
		Drainer+"-not-ready-timeout",
		o.NotReadyTimeout,
		"Set the time after which a drain of the whole node ignores a pod that is not ready.",
	)
}

// Validate checks the options and returns each error that it finds.
// Kubernetes: cmd/kube-controller-manager/app/options/deploymentcontroller.go: DeploymentControllerOptions.Validate
// NVSentinel: node-drainer/pkg/config/config.go: setTimeoutDefaults
func (o *DrainerControllerOptions) Validate() []error {
	errs := validateController(Drainer, o.Client, &o.ConcurrentReconciles)
	errs = append(errs, validateEvents(Drainer, o.Client, o.NormalEventQPS)...)

	if o.EvictionTimeout <= 0 {
		errs = append(errs, fmt.Errorf("--%s-eviction-timeout must be positive, got %s", Drainer, o.EvictionTimeout))
	}

	if o.NotReadyTimeout <= 0 {
		errs = append(errs, fmt.Errorf("--%s-not-ready-timeout must be positive, got %s", Drainer, o.NotReadyTimeout))
	}

	return errs
}
