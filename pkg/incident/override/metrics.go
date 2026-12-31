package override

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

var (
	// overridesApplied counts the fields of the incidents that the override rules changed, by rule and field.
	// NVSentinel: platform-connectors/pkg/transformers/overrides/metrics.go: overridesApplied
	overridesApplied = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemIncidentService,
			Name:           "overrides_applied_total",
			Help:           "The fields of the incidents that the override rules changed, by rule and field.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"rule", "field"},
	)

	// evaluationErrors counts the evaluations of the override rules that failed, each of which fails its call.
	// NVSentinel: platform-connectors/pkg/transformers/overrides/metrics.go: evaluationErrors
	evaluationErrors = metrics.NewCounter(&metrics.CounterOpts{
		Namespace:      sharedtypes.MetricsNamespace,
		Subsystem:      sharedtypes.MetricsSubsystemIncidentService,
		Name:           "override_evaluation_errors_total",
		Help:           "The evaluations of the override rules that failed: each fails its call.",
		StabilityLevel: metrics.ALPHA,
	})

	// registerOnce registers the metrics once.
	registerOnce sync.Once
)

// registerMetrics adds the metrics to the registry of /metrics; a second call does nothing.
func registerMetrics() {
	registerOnce.Do(func() {
		legacyregistry.MustRegister(overridesApplied, evaluationErrors)
	})
}
