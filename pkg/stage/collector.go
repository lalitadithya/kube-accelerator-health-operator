package stage

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
)

// The descriptions of the gauges of the collector.
var (
	// incidentsDesc describes the gauge of the Incidents by the type, the status and the reason of each condition.
	// NVSentinel: fault-quarantine/pkg/metrics/metrics.go: currentQuarantinedNodes
	incidentsDesc = prometheus.NewDesc("accelerator_health_incidents",
		"The Incidents by the type, the status and the reason of each of their conditions.",
		[]string{labelCondition, labelStatus, labelReason}, nil)
	// conditionAgeDesc describes the gauge of the age of the oldest condition of each type, status and reason.
	// NVSentinel: node-drainer/pkg/metrics/metrics.go: awaitingCompletionEventTimestamp
	conditionAgeDesc = prometheus.NewDesc("accelerator_health_incident_condition_age_seconds",
		"The age of the oldest condition of the Incidents since its last transition, by type, status and reason.",
		[]string{labelCondition, labelStatus, labelReason}, nil)
	// openFailuresDesc describes the gauge of the open failures by type.
	// NVSentinel: janitor/pkg/ttl/nodehealth.go: openFaults
	openFailuresDesc = prometheus.NewDesc("accelerator_health_incident_open_failures",
		"The open failures of the Incidents, by type.", []string{"type"}, nil)
	// openFailureAgeDesc describes the gauge of the age of the oldest open failure of each type.
	// NVSentinel: janitor/pkg/ttl/nodehealth.go: openFaultOldestAge
	openFailureAgeDesc = prometheus.NewDesc("accelerator_health_incident_open_failure_oldest_age_seconds",
		"The age of the oldest open failure of the Incidents since it opened, by type.", []string{"type"}, nil)
)

// incidentCollector reads the Incidents of a cache at each scrape.
type incidentCollector struct {
	// reader reads the Incidents, such as the cache of a manager.
	reader client.Reader
	// now returns the time of a scrape.
	now func() time.Time
}

// NewIncidentCollector returns the collector of the Incidents of reader, a cache with the conditions and the failures.
func NewIncidentCollector(reader client.Reader) prometheus.Collector {
	return &incidentCollector{reader: reader, now: time.Now}
}

// Describe implements prometheus.Collector.
func (c *incidentCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- incidentsDesc

	ch <- conditionAgeDesc

	ch <- openFailuresDesc

	ch <- openFailureAgeDesc
}

// conditionKey is the labels of a condition in the gauges.
type conditionKey struct {
	// condition, status and reason are the type, the status and the reason of the condition.
	condition, status, reason string
}

// Collect implements prometheus.Collector. A failed read of the cache gives no sample.
func (c *incidentCollector) Collect(ch chan<- prometheus.Metric) {
	list := &v1alpha1.IncidentList{}
	if err := c.reader.List(context.Background(), list); err != nil {
		klog.ErrorS(err, "Failed to list the Incidents for the metrics")

		return
	}

	now := c.now()
	counts, ages := map[conditionKey]int{}, map[conditionKey]float64{}
	failures, failureAges := map[string]int{}, map[string]float64{}

	for i := range list.Items {
		incident := &list.Items[i]

		for _, condition := range incident.Status.Conditions {
			key := conditionKey{condition.Type, string(condition.Status), condition.Reason}
			counts[key]++
			ages[key] = max(ages[key], now.Sub(condition.LastTransitionTime.Time).Seconds())
		}

		for _, entry := range incident.Spec.Incidents {
			if entry.Status != metav1.ConditionTrue {
				continue
			}

			opened := incident.CreationTimestamp.Time
			if entry.LastTransitionTime != nil {
				opened = entry.LastTransitionTime.Time
			}

			failures[string(entry.Type)]++
			failureAges[string(entry.Type)] = max(failureAges[string(entry.Type)], now.Sub(opened).Seconds())
		}
	}

	for key, count := range counts {
		ch <- prometheus.MustNewConstMetric(incidentsDesc, prometheus.GaugeValue, float64(count), key.condition,
			key.status, key.reason)

		ch <- prometheus.MustNewConstMetric(conditionAgeDesc, prometheus.GaugeValue, ages[key], key.condition,
			key.status, key.reason)
	}

	for failureType, count := range failures {
		ch <- prometheus.MustNewConstMetric(openFailuresDesc, prometheus.GaugeValue, float64(count), failureType)

		ch <- prometheus.MustNewConstMetric(openFailureAgeDesc, prometheus.GaugeValue, failureAges[failureType],
			failureType)
	}
}
