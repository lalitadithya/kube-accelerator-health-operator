package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// registerMetrics adds the client metrics that are off by default, and the metrics of the shared packages, to /metrics.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(metrics.MetricRequestLatency, metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry)
	metrics.Registry.MustRegister(append(ruleset.Metrics(), breaker.Metrics()...)...)
}
