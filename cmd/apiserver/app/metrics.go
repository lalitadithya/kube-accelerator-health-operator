package app

import (
	"sync"

	"k8s.io/component-base/metrics/legacyregistry"
	_ "k8s.io/component-base/metrics/prometheus/restclient"

	apiserveroptions "github.com/lalitadithya/kube-accelerator-health-operator/cmd/apiserver/app/options"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcratelimit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mongodb"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/postgresql"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/featureflags"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/ruleset"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// registerOnce makes sure that the metrics register once in the process.
var registerOnce sync.Once

// registerMetrics adds to /metrics, once, the build, the shared metrics, and the metrics of the storage and the limits.
func registerMetrics() {
	registerOnce.Do(func() {
		legacyregistry.RawMustRegister(ruleset.Metrics()...)
		legacyregistry.RawMustRegister(featureflags.Metrics()...)
		legacyregistry.RawMustRegister(productversion.BuildInfo())
		grpcratelimit.RegisterMetrics()
		mongodb.RegisterMetrics()
		postgresql.RegisterMetrics()
		mvcc.RegisterMetrics()
	})
}

// setFeatureFlags sets the gauge of each boolean option of the apiserver.
func setFeatureFlags(opts apiserveroptions.CompletedOptions) {
	featureflags.Set(Module, "history-enabled", opts.HistoryEnabled)
	featureflags.Set(Module, "incident-webhook-enabled", opts.IncidentWebhookEnabled)
	featureflags.Set(Module, "grpc-primary-rate-limit-enabled", opts.PrimaryLimits.Enabled)
	featureflags.Set(Module, "grpc-secondary-rate-limit-enabled", opts.SecondaryLimits.Enabled)
	featureflags.Set(Module, "audit-log-compress", opts.Audit.LogOptions.Compress)
	featureflags.Set(Module, "valkey-lock", opts.ValkeyAddress != "")
}
