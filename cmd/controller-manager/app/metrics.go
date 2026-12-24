package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// registerMetrics adds the client metrics that are off by default, the build, and the shared metrics to /metrics.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(
		metrics.MetricRequestLatency,
		metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry,
	)
	metrics.Registry.MustRegister(append(ruleset.Metrics(), breaker.Metrics()...)...)
	metrics.Registry.MustRegister(productversion.BuildInfo())
}
