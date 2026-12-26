package app

import (
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/cmd/controller-manager/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/breaker"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/featureflags"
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
	metrics.Registry.MustRegister(featureflags.Metrics()...)
	metrics.Registry.MustRegister(productversion.BuildInfo())
}

// setFeatureFlags sets the gauge of each boolean option of the controller-manager.
func setFeatureFlags(opts options.CompletedOptions) {
	featureflags.Set(serviceName, "use-service-account-credentials", opts.UseServiceAccountCredentials)
	featureflags.Set(serviceName, "incidents-from-apiserver", opts.IncidentsFromAPIServer)
	featureflags.Set(serviceName, "metrics-secure", opts.MetricsSecure)
	featureflags.Set(serviceName, "leader-elect", opts.LeaderElection.LeaderElect)
	featureflags.Set(serviceName, "incident-node-conditions", opts.Incident.NodeConditions)
	featureflags.Set(serviceName, "incident-node-state-label", opts.Incident.NodeStateLabel)
}
