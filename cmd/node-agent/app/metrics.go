package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// registerMetrics adds the client metrics that are off by default, and the build, to /metrics.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(
		metrics.MetricRequestLatency,
		metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry,
	)
	metrics.Registry.MustRegister(productversion.BuildInfo())
}
