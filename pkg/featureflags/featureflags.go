package featureflags

import (
	"github.com/prometheus/client_golang/prometheus"
)

// enabled is 1 for each boolean option of a binary that is on, and 0 for each one that is off.
// NVSentinel: commons/pkg/metrics/featureflags.go: NewRegistry
var enabled = prometheus.NewGaugeVec(
	prometheus.GaugeOpts{
		Name: "accelerator_health_feature_flag_enabled",
		Help: "The boolean options of each binary, by service and flag: 1 when the option is on, and 0 when it is off.",
	},
	[]string{"service", "flag"},
)

// Metrics returns the metrics of the package, for the registry of the binary.
func Metrics() []prometheus.Collector {
	return []prometheus.Collector{enabled}
}

// Set sets the gauge of the option flag of service: 1 when isOn is true, else 0.
// NVSentinel: commons/pkg/metrics/featureflags.go: Registry.Set
func Set(service, flag string, isOn bool) {
	value := 0.0
	if isOn {
		value = 1
	}

	enabled.WithLabelValues(service, flag).Set(value)
}
