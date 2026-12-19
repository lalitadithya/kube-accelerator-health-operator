package stage

// This file is the metrics that the stages share, on /metrics of each controller-manager pod. Each stage writes its
// section and its condition only through Record. So Record counts the transitions of the conditions, and observes the
// durations from the times of the status. No label has a node name: the cardinality must not grow with the fleet.

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The labels of the metrics. labelStage is also the key of the stage in the logs.
const (
	labelStage     = "stage"
	labelCondition = "condition"
	labelStatus    = "status"
	labelReason    = "reason"
)

var (
	// stageTransitions counts the changes of the condition of a stage, by stage, condition, status and reason.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: nodesQuarantined
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: eventsProcessed
	stageTransitions = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_stage_transitions_total",
		Help: "The changes of the condition of a stage in the Incidents, by stage, condition, status and reason.",
	}, []string{labelStage, labelCondition, labelStatus, labelReason})

	// stageDuration is the time from the start of a stage to its end, by stage and reason: Succeeded or Failed.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: podEvictionDuration
	// NVSentinel: janitor/pkg/metrics/metrics.go: actionMTTR
	stageDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "accelerator_health_stage_duration_seconds",
		Help: "The time from the start of a stage, as its section records it, to its end, by stage and reason: " +
			"Succeeded or Failed.",
		Buckets: prometheus.ExponentialBuckets(0.1, 2, 22),
	}, []string{labelStage, labelReason})

	// stageStartDelay is the time from the event that allows a stage to its start: the failure for the quarantine,
	// the quarantine for the drain, and the drain for the remediation.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: nodeQuarantineDuration
	// NVSentinel: fault-remediation/pkg/metrics/metrics.go: crGenerateDuration
	stageStartDelay = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name: "accelerator_health_stage_start_delay_seconds",
		Help: "The time from the event that allows a stage to its start: from the failure to the quarantine, from " +
			"the quarantine to the drain, and from the drain to the remediation.",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 22),
	}, []string{labelStage})

	// ruleSetMatches counts the rule sets that a stage records as its decision, by stage and rule set.
	// NVSentinel: commons/pkg/ruleset/metrics.go: ruleSetMatches
	ruleSetMatches = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "accelerator_health_rule_set_matches_total",
		Help: "The rule sets that a stage recorded as the rule of its decision, by stage and rule set.",
	}, []string{labelStage, "rule_set"})

	// recoveryDuration is the time from the creation of an Incident to the release of its node.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: nodeRemediationDuration
	recoveryDuration = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "accelerator_health_incident_recovery_duration_seconds",
		Help:    "The time from the creation of an Incident to the release of its node by the quarantine stage.",
		Buckets: prometheus.ExponentialBuckets(10, 1.5, 28),
	})
)

func init() {
	metrics.Registry.MustRegister(stageTransitions, stageDuration, stageStartDelay, ruleSetMatches, recoveryDuration)
}

// observeRecord records the metrics of a write of Record: the transition of the condition, the duration and the start
// delay of the stage, a new rule set, and the recovery at the release. before is the Incident before the write, and
// now the time of the write.
func observeRecord(stage string, before *v1alpha1.Incident, section *v1alpha1.IncidentStatus,
	condition metav1.Condition, now time.Time) {
	if ruleSet, previous := ruleSetsOf(section, &before.Status); ruleSet != "" && ruleSet != previous {
		ruleSetMatches.WithLabelValues(stage, ruleSet).Inc()
	}

	if condition.Type == "" {
		return
	}

	current := meta.FindStatusCondition(before.Status.Conditions, condition.Type)
	if current != nil && current.Status == condition.Status && current.Reason == condition.Reason {
		return
	}

	stageTransitions.WithLabelValues(stage, condition.Type, string(condition.Status), condition.Reason).Inc()
	observeTransition(stage, before, section, condition, now)
}

// observeTransition observes the times of a transition of the condition of a stage: the duration of the stage at its
// end, its start delay at its start, and the recovery of the node at the release.
func observeTransition(stage string, before *v1alpha1.Incident, section *v1alpha1.IncidentStatus,
	condition metav1.Condition, now time.Time) {
	if start := startTimeOf(section); start != nil &&
		(condition.Reason == v1alpha1.ReasonSucceeded || condition.Reason == v1alpha1.ReasonFailed) {
		stageDuration.WithLabelValues(stage, condition.Reason).Observe(now.Sub(start.Time).Seconds())
	}

	if allowed, ok := allowedAt(before, condition); ok {
		stageStartDelay.WithLabelValues(stage).Observe(now.Sub(allowed).Seconds())
	}

	if condition.Type == v1alpha1.ConditionQuarantined && condition.Reason == v1alpha1.ReasonUnquarantined &&
		!before.CreationTimestamp.IsZero() {
		recoveryDuration.Observe(now.Sub(before.CreationTimestamp.Time).Seconds())
	}
}

// ruleSetsOf returns the rule set of the section of a write, and the rule set of the same section before the write.
// The section of the quarantine has no rule set.
func ruleSetsOf(section, before *v1alpha1.IncidentStatus) (string, string) {
	switch {
	case section.Drain != nil:
		return section.Drain.RuleSet, ptrField(before.Drain, func(s *v1alpha1.DrainStatus) string { return s.RuleSet })
	case section.Remediation != nil:
		return section.Remediation.RuleSet, ptrField(before.Remediation,
			func(s *v1alpha1.RemediationStatus) string { return s.RuleSet })
	case section.Revalidation != nil:
		return section.Revalidation.RuleSet, ptrField(before.Revalidation,
			func(s *v1alpha1.RevalidationStatus) string { return s.RuleSet })
	default:
		return "", ""
	}
}

// ptrField returns the field of a section that field reads, or "" for no section.
func ptrField[S any](section *S, field func(*S) string) string {
	if section == nil {
		return ""
	}

	return field(section)
}

// startTimeOf returns the start time of the section of status that has one.
func startTimeOf(status *v1alpha1.IncidentStatus) *metav1.Time {
	switch {
	case status.Drain != nil:
		return status.Drain.StartTime
	case status.Remediation != nil:
		return status.Remediation.StartTime
	case status.Revalidation != nil:
		return status.Revalidation.StartTime
	default:
		return nil
	}
}

// allowedAt returns the time of the event that allowed the start that condition records, and whether the condition is
// such a start: the quarantine after the last failure that opened, the drain after the quarantine, and the
// remediation after the drain.
func allowedAt(before *v1alpha1.Incident, condition metav1.Condition) (time.Time, bool) {
	switch {
	case condition.Type == v1alpha1.ConditionQuarantined && condition.Status == metav1.ConditionTrue:
		return lastOpened(before)
	case condition.Type == v1alpha1.ConditionDrained && condition.Reason == v1alpha1.ReasonInProgress:
		return transitionOf(before, v1alpha1.ConditionQuarantined)
	case condition.Type == v1alpha1.ConditionRemediated && condition.Reason == v1alpha1.ReasonInProgress:
		return transitionOf(before, v1alpha1.ConditionDrained)
	default:
		return time.Time{}, false
	}
}

// lastOpened returns the last time that a failure of the Incident opened, when a cache keeps the failures.
func lastOpened(incident *v1alpha1.Incident) (time.Time, bool) {
	var last time.Time

	for _, entry := range incident.Spec.Incidents {
		if entry.Status == metav1.ConditionTrue && entry.LastTransitionTime != nil &&
			entry.LastTransitionTime.After(last) {
			last = entry.LastTransitionTime.Time
		}
	}

	return last, !last.IsZero()
}

// transitionOf returns the time that the condition of the type became True.
func transitionOf(incident *v1alpha1.Incident, conditionType string) (time.Time, bool) {
	condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)
	if condition == nil || condition.Status != metav1.ConditionTrue {
		return time.Time{}, false
	}

	return condition.LastTransitionTime.Time, true
}
