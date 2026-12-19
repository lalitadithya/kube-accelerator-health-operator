package app

// This file is the metrics of the process that controller-runtime does not register.

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/quarantine/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
)

// registerMetrics adds metrics to the registry of /metrics. It must run before the clients exist.
//
//   - The latency, the waits of the client rate limiter and the retries of the requests to the kube-apiserver. They
//     are not on by default.
//   - The metrics of the packages that the apiserver also uses. Each binary serves another registry, so such a
//     package registers nothing.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(metrics.MetricRequestLatency, metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry)
	metrics.Registry.MustRegister(append(ruleset.Metrics(), breaker.Metrics()...)...)
}
