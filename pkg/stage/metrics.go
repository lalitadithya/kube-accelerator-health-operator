package stage

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The labels of the metrics.
const (
	// labelStage is the label of the stage, and the key of the stage in the logs.
	labelStage = "stage"
	// labelCondition is the label of the type of a condition.
	labelCondition = "condition"
	// labelStatus is the label of the status of a condition.
	labelStatus = "status"
	// labelReason is the label of the reason of a condition.
	labelReason = "reason"
)

var (
	// stageTransitions counts the changes of the condition of a stage, by stage, condition, status and reason.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: TotalNodesQuarantined
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: EventsProcessed
	stageTransitions = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_stage_transitions_total",
			Help: "The changes of the condition of a stage in the Incidents, by stage, condition, status and reason.",
		},
		[]string{labelStage, labelCondition, labelStatus, labelReason},
	)

	// recoveryDuration is the time from the creation of an Incident to the release of the quarantine of its node.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: NodeRemediationDurationSeconds
	recoveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name: "accelerator_health_incident_recovery_duration_seconds",
		Help: "The time from the creation of an Incident to the release of the quarantine of its node by the quarantine " +
			"stage. A release with no quarantine before it, such as after a circuit breaker, adds no sample.",
		Buckets: prometheus.ExponentialBuckets(10, 1.5, 28),
	})
)

// init registers the metrics of the stages with the registry of controller-runtime.
func init() {
	metrics.Registry.MustRegister(stageTransitions, recoveryDuration)
}

// RegisterTransitions adds 0 for each reason of the condition of stage: status True for ReasonSucceeded, else False.
func RegisterTransitions(stage, conditionType string, reasons ...string) {
	for _, reason := range reasons {
		status := metav1.ConditionFalse
		if reason == incidentv1alpha1.ReasonSucceeded {
			status = metav1.ConditionTrue
		}

		stageTransitions.WithLabelValues(stage, conditionType, string(status), reason)
	}
}

// observeRecord records the metrics of a write of Record, with before the Incident before the write, and now its time.
func observeRecord(stage string, before *incidentv1alpha1.Incident, condition metav1.Condition, now time.Time) {
	if condition.Type == "" {
		return
	}

	current := meta.FindStatusCondition(before.Status.Conditions, condition.Type)

	sameState := current != nil && current.Status == condition.Status && current.Reason == condition.Reason
	if sameState {
		return
	}

	stageTransitions.WithLabelValues(stage, condition.Type, string(condition.Status), condition.Reason).Inc()

	releasedHeldQuarantine := condition.Type == incidentv1alpha1.ConditionQuarantined &&
		condition.Reason == incidentv1alpha1.ReasonUnquarantined &&
		current != nil && current.Status == metav1.ConditionTrue
	if releasedHeldQuarantine && !before.CreationTimestamp.IsZero() {
		recoveryDuration.Observe(now.Sub(before.CreationTimestamp.Time).Seconds())
	}
}
