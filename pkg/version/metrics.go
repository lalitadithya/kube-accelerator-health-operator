package version

import (
	"github.com/prometheus/client_golang/prometheus"
	componentversion "k8s.io/component-base/version"
)

// BuildInfo returns the gauge accelerator_health_build_info with the value 1, the version and the commit as labels.
// Kubernetes: staging/src/k8s.io/component-base/metrics/prometheus/version/metrics.go: buildInfo
func BuildInfo() prometheus.Collector {
	buildInfo := prometheus.NewGaugeVec(
		prometheus.GaugeOpts{
			Name: "accelerator_health_build_info",
			Help: "The build of the binary, with the value 1: the version and the git commit of the logs.",
		},
		[]string{"version", "commit"},
	)

	buildInfo.WithLabelValues(Get(), componentversion.Get().GitCommit).Set(1)

	return buildInfo
}
