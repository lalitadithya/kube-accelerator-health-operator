package mongodb

import (
	"context"
	"errors"
	"strconv"
	"sync"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/groupcommit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/grouplock"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/storage/mvcc"
)

// The namespace, the subsystems and the labels of the metrics of the driver.
const (
	// metricsNamespace is the namespace of the metrics.
	metricsNamespace = "accelerator_health"

	// subsystemMongoDB is the subsystem of the metrics of MongoDB only.
	subsystemMongoDB = "mongodb"

	// labelResource is the label of the resource.
	labelResource = "resource"

	// labelReason is the label of the reason.
	labelReason = "reason"
)

// The reasons of a 410 answer, in the metric tooOld.
const (
	// tooOldNoSlot is an older revision with no recorded time and no slot.
	tooOldNoSlot = "no_slot"

	// tooOldSnapshotWindow is a recorded time before the snapshot window of MongoDB.
	tooOldSnapshotWindow = "snapshot_window"

	// tooOldNoClusterTime is a watch from a revision with no known cluster time.
	tooOldNoClusterTime = "no_cluster_time"

	// tooOldInsideGroup is an exact read at a revision inside a group, which no snapshot holds.
	tooOldInsideGroup = "inside_group"
)

// The reasons of the end of a change stream, in the metric of the watch ends of mvcc.
const (
	// endTooOld is a watch from a revision with no known cluster time.
	endTooOld = "too_old"

	// endOpenFailed is a change stream that did not open.
	endOpenFailed = "open_failed"

	// endClosedCursor is a cursor that the server closed.
	endClosedCursor = "closed_cursor"

	// endNewCursor is a change stream that the client started again on a new cursor.
	endNewCursor = "new_cursor"

	// endStreamError is any other error of the change stream.
	endStreamError = "stream_error"
)

// latencyBuckets are the buckets of the durations of the driver, in seconds, from 0.5 ms to 30 s.
var latencyBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

var (
	// transactionRetries counts the runs of the transaction of a group after the first one.
	transactionRetries = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: subsystemMongoDB,
			Name:      "transaction_retries_total",
			Help: "The runs of the transaction of a group of writes after the first one, such as after a WriteConflict " +
				"on the counter with another replica.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// slotRecordFailures counts the records of the slots of the cluster times that failed. The recorder tries again.
	slotRecordFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemMongoDB,
			Name:           "slot_record_failures_total",
			Help:           "The records of the cluster times of revisions that failed. The recorder tries again in 1 s.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// tooOld counts the reads and the watches that are too old: the 410 answers, by reason.
	tooOld = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: subsystemMongoDB,
			Name:      "too_old_total",
			Help: "The reads and the watches of the MongoDB storage that are too old, by reason: no_slot, " +
				"snapshot_window, no_cluster_time or inside_group.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource, labelReason},
	)

	// commandDuration is the duration of each command of the client.
	commandDuration = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemMongoDB,
			Name:           "command_duration_seconds",
			Help:           "The duration of the commands of the MongoDB client of the apiserver, by command.",
			Buckets:        latencyBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"command"},
	)

	// commandFailures counts the commands of the client that failed, by command and error code.
	commandFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemMongoDB,
			Name:           "command_failures_total",
			Help:           "The commands of the MongoDB client of the apiserver that failed, by command and error code.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"command", "code"},
	)

	// poolCheckedOut is the number of the connections of the pool that are in use.
	poolCheckedOut = metrics.NewGauge(&metrics.GaugeOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "pool_checked_out_connections",
		Help:           "The connections of the pool of the MongoDB client of the apiserver that are in use.",
		StabilityLevel: metrics.ALPHA,
	})

	// poolCheckoutDuration is the time to get a connection of the pool.
	poolCheckoutDuration = metrics.NewHistogram(&metrics.HistogramOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "pool_checkout_duration_seconds",
		Help:           "The time to get a connection of the pool of the MongoDB client of the apiserver.",
		Buckets:        latencyBuckets,
		StabilityLevel: metrics.ALPHA,
	})

	// poolCheckoutFailures counts the connections that the pool did not give, by reason.
	poolCheckoutFailures = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemMongoDB,
			Name:           "pool_checkout_failures_total",
			Help:           "The connections that the pool of the MongoDB client of the apiserver did not give, by reason.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelReason},
	)

	// oldestEntryAge is the age of the oldest entry of the history, from the time of its insert.
	oldestEntryAge = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      metricsNamespace,
			Subsystem:      subsystemMongoDB,
			Name:           "oldest_entry_age_seconds",
			Help:           "The age of the oldest entry of the history from the time of its insert, by resource.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelResource},
	)

	// registerMetricsOnce adds the metrics to the registry once.
	registerMetricsOnce sync.Once
)

// RegisterMetrics adds the metrics of the driver and of its packages to /metrics, each check-out failure at 0, once.
func RegisterMetrics() {
	registerMetricsOnce.Do(func() {
		mvcc.RegisterMetrics()
		groupcommit.RegisterMetrics()
		grouplock.RegisterMetrics()
		legacyregistry.MustRegister(
			transactionRetries,
			slotRecordFailures,
			tooOld,
			commandDuration,
			commandFailures,
			poolCheckedOut,
			poolCheckoutDuration,
			poolCheckoutFailures,
			oldestEntryAge,
		)

		poolCheckoutFailures.WithLabelValues(event.ReasonTimedOut)
		poolCheckoutFailures.WithLabelValues(event.ReasonConnectionErrored)
		poolCheckoutFailures.WithLabelValues(event.ReasonPoolClosed)
	})
}

// registerSeries adds the series of the counters of the resource at 0, after RegisterMetrics.
func registerSeries(resource string) {
	mvcc.RegisterWatchEnds(resource, endTooOld, endOpenFailed, endClosedCursor, endNewCursor, endStreamError)
	grouplock.RegisterSeries(resource)
	transactionRetries.WithLabelValues(resource)
	slotRecordFailures.WithLabelValues(resource)
	tooOld.WithLabelValues(resource, tooOldNoSlot)
	tooOld.WithLabelValues(resource, tooOldSnapshotWindow)
	tooOld.WithLabelValues(resource, tooOldNoClusterTime)
	tooOld.WithLabelValues(resource, tooOldInsideGroup)
}

// metricsMonitor returns the command monitor of the metrics of the commands. It then calls next, when next is not nil.
func metricsMonitor(next *event.CommandMonitor) *event.CommandMonitor {
	if next == nil {
		next = &event.CommandMonitor{}
	}

	return &event.CommandMonitor{
		Started: next.Started,
		Succeeded: func(ctx context.Context, succeededEvent *event.CommandSucceededEvent) {
			commandDuration.WithLabelValues(succeededEvent.CommandName).Observe(succeededEvent.Duration.Seconds())

			if next.Succeeded != nil {
				next.Succeeded(ctx, succeededEvent)
			}
		},
		Failed: func(ctx context.Context, failedEvent *event.CommandFailedEvent) {
			commandDuration.WithLabelValues(failedEvent.CommandName).Observe(failedEvent.Duration.Seconds())
			commandFailures.WithLabelValues(failedEvent.CommandName, errorCode(failedEvent.Failure)).Inc()

			if next.Failed != nil {
				next.Failed(ctx, failedEvent)
			}
		},
	}
}

// errorCode returns the code of a server error of MongoDB as a label, or other.
func errorCode(err error) string {
	var commandErr mongo.CommandError
	if errors.As(err, &commandErr) && commandErr.Code != 0 {
		return strconv.Itoa(int(commandErr.Code))
	}

	return "other"
}

// poolMonitor returns the pool monitor of the metrics of the pool.
func poolMonitor() *event.PoolMonitor {
	return &event.PoolMonitor{
		Event: func(poolEvent *event.PoolEvent) {
			switch poolEvent.Type {
			case event.ConnectionCheckedOut:
				poolCheckedOut.Inc()
				poolCheckoutDuration.Observe(poolEvent.Duration.Seconds())
			case event.ConnectionCheckedIn:
				poolCheckedOut.Dec()
			case event.ConnectionCheckOutFailed:
				poolCheckoutDuration.Observe(poolEvent.Duration.Seconds())
				poolCheckoutFailures.WithLabelValues(poolEvent.Reason).Inc()
			}
		},
	}
}
