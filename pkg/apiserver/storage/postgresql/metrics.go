package postgresql

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The reasons of the end of a watch, in the metric of the watch ends of mvcc.
const (
	// endTooOld is a watch from a revision before the kept events, or with a missed event.
	endTooOld = "too_old"

	// endOpenFailed is a LISTEN connection that did not open.
	endOpenFailed = "open_failed"

	// endConnectionLost is a LISTEN connection that ended, or that did not answer a ping.
	endConnectionLost = "connection_lost"

	// endReadFailed is a read of the events that failed.
	endReadFailed = "read_failed"
)

var (
	// retentionFailures counts the deletes of the expired events that failed. The timer tries again.
	retentionFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      "accelerator_health",
			Subsystem:      "postgresql",
			Name:           "retention_failures_total",
			Help:           "The deletes of the expired events of the watches that failed, by resource. The timer tries again.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"resource"},
	)

	// registerMetricsOnce adds the metrics to the registry once.
	registerMetricsOnce sync.Once
)

// RegisterMetrics adds the metrics of the driver and of mvcc to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetricsOnce.Do(func() {
		mvcc.RegisterMetrics()
		legacyregistry.MustRegister(retentionFailures)
	})
}

// registerSeries adds the series of the counters of the resource at 0, after RegisterMetrics.
func registerSeries(resource string) {
	mvcc.RegisterWatchEnds(resource, endTooOld, endOpenFailed, endConnectionLost, endReadFailed)
	retentionFailures.WithLabelValues(resource)
}
