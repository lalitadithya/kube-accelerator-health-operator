package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/node-agent/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/featureflags"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// registerMetrics adds the client metrics that are off by default, the boolean options and the build, to /metrics.
func registerMetrics() {
	metrics.RegisterRESTClientMetrics(
		metrics.MetricRequestLatency,
		metrics.MetricRateLimiterLatency,
		metrics.MetricRequestRetry,
	)
	metrics.Registry.MustRegister(featureflags.Metrics()...)
	metrics.Registry.MustRegister(productversion.BuildInfo())
}

// setFeatureFlags sets the gauge of each boolean option of the node-agent.
func setFeatureFlags(opts options.CompletedOptions) {
	featureflags.Set(serviceName, "incident-relay-info-only", opts.IncidentRelayInfoOnly)
}
