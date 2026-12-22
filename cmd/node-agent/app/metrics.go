package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// registerMetrics adds the client metrics that are off by default to /metrics.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(metrics.MetricRequestLatency, metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry)
}
