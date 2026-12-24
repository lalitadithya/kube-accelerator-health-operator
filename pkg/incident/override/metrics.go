package override

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

const (
	// metricsNamespace is the namespace of the metrics of the override rules.
	metricsNamespace = "accelerator_health"
	// metricsSubsystem is the subsystem of the metrics of the override rules: the incident service.
	metricsSubsystem = "incident_service"
)

// The fields that a rule changes, in the metric overridesApplied.
const (
	// fieldStatus is the status of an incident.
	fieldStatus = "status"
	// fieldRecoveryLadder is the recovery ladder of an incident.
	fieldRecoveryLadder = "recoveryLadder"
)

var (
	// overridesApplied counts the fields of the incidents that the override rules changed, by rule and field.
	// NVSentinel: platform-connectors/pkg/transformers/overrides/metrics.go: overridesApplied
	overridesApplied = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      metricsSubsystem,
			Name:           "overrides_applied_total",
			Help:           "The fields of the incidents that the override rules changed, by rule and field.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"rule", "field"},
	)

	// evaluationErrors counts the evaluations of the override rules that failed, each of which fails its call.
	// NVSentinel: platform-connectors/pkg/transformers/overrides/metrics.go: evaluationErrors
	evaluationErrors = metrics.NewCounter(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      metricsSubsystem,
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
