package mongodb

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"time"

	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The namespace, the subsystems and the labels of the metrics of the driver.
const (
	// metricsNamespace is the namespace of the metrics.
	metricsNamespace = "accelerator_health"

	// subsystemStorage is the subsystem of the metrics that any storage driver can have.
	subsystemStorage = "storage"

	// subsystemMongoDB is the subsystem of the metrics of MongoDB only, and the name of the backend.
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
)

// The reasons of the end of a change stream, in the metric watchEnds.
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
	// writeLockWait is the wait of a write for the write lock of its resource in the process.
	writeLockWait = metrics.NewHistogramVec(&metrics.HistogramOpts{
		Namespace: metricsNamespace,
		Subsystem: subsystemStorage,
		Name:      "write_lock_wait_seconds",
		Help: "The wait of a write of the MongoDB storage for the write lock of its resource in the replica. " +
			"The lock sets the limit of the writes of a replica.",
		Buckets:        latencyBuckets,
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource})

	// transactionRetries counts the runs of the transaction of a write after the first one.
	transactionRetries = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: subsystemMongoDB,
		Name:      "transaction_retries_total",
		Help: "The runs of the transaction of a write after the first one, such as after a WriteConflict on the " +
			"counter with another replica.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource})

	// revision is the last revision that the driver wrote or read.
	revision = metrics.NewGaugeVec(&metrics.GaugeOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemStorage,
		Name:           "revision",
		Help:           "The last revision that the MongoDB storage wrote or read, by resource.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource})

	// slotRecordFailures counts the records of the slots of the cluster times that failed. The timer tries again.
	slotRecordFailures = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "slot_record_failures_total",
		Help:           "The records of the cluster times of revisions that failed. The timer tries again.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource})

	// tooOld counts the reads and the watches that are too old: the 410 answers, by reason.
	tooOld = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: subsystemMongoDB,
		Name:      "too_old_total",
		Help: "The reads and the watches of the MongoDB storage that are too old, by reason: no_slot, " +
			"snapshot_window or no_cluster_time.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource, labelReason})

	// watchEnds counts the change streams that ended with an error, by reason.
	// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: resumeTokenRecoveries
	watchEnds = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: metricsNamespace,
		Subsystem: subsystemStorage,
		Name:      "watch_ends_total",
		Help: "The change streams that ended with an error, by resource and reason: too_old, open_failed, " +
			"closed_cursor, new_cursor or stream_error. The watch cache then lists again.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelResource, labelReason})

	// commandDuration is the duration of each command of the client.
	commandDuration = metrics.NewHistogramVec(&metrics.HistogramOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "command_duration_seconds",
		Help:           "The duration of the commands of the MongoDB client of the apiserver, by command.",
		Buckets:        latencyBuckets,
		StabilityLevel: metrics.ALPHA,
	}, []string{"command"})

	// commandFailures counts the commands of the client that failed, by command and error code.
	commandFailures = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "command_failures_total",
		Help:           "The commands of the MongoDB client of the apiserver that failed, by command and error code.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"command", "code"})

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
	poolCheckoutFailures = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace:      metricsNamespace,
		Subsystem:      subsystemMongoDB,
		Name:           "pool_checkout_failures_total",
		Help:           "The connections that the pool of the MongoDB client of the apiserver did not give, by reason.",
		StabilityLevel: metrics.ALPHA,
	}, []string{labelReason})

	// registerMetrics adds the metrics to the registry once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the driver to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(writeLockWait, transactionRetries, revision, slotRecordFailures, tooOld,
			watchEnds, commandDuration, commandFailures, poolCheckedOut, poolCheckoutDuration, poolCheckoutFailures)
		legacyregistry.CustomMustRegister(watchLags)
	})
}

// metricsMonitor returns the command monitor of the metrics of the commands.
func metricsMonitor() *event.CommandMonitor {
	return &event.CommandMonitor{
		Succeeded: func(_ context.Context, e *event.CommandSucceededEvent) {
			commandDuration.WithLabelValues(e.CommandName).Observe(e.Duration.Seconds())
		},
		Failed: func(_ context.Context, e *event.CommandFailedEvent) {
			commandDuration.WithLabelValues(e.CommandName).Observe(e.Duration.Seconds())
			commandFailures.WithLabelValues(e.CommandName, errorCode(e.Failure)).Inc()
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
	return &event.PoolMonitor{Event: func(e *event.PoolEvent) {
		switch e.Type {
		case event.ConnectionCheckedOut:
			poolCheckedOut.Inc()
			poolCheckoutDuration.Observe(e.Duration.Seconds())
		case event.ConnectionCheckedIn:
			poolCheckedOut.Dec()
		case event.ConnectionCheckOutFailed:
			poolCheckoutDuration.Observe(e.Duration.Seconds())
			poolCheckoutFailures.WithLabelValues(e.Reason).Inc()
		}
	}}
}

// observeLockWait records the wait for the write lock from start.
func (d *Driver) observeLockWait(start time.Time) {
	writeLockWait.WithLabelValues(d.resource).Observe(time.Since(start).Seconds())
}

// The descriptions of the lag of the change streams.
var (
	// watchLagDesc describes the lag of the change streams of a resource.
	watchLagDesc = metrics.NewDesc("accelerator_health_storage_watch_lag_seconds",
		"The seconds since the last proof that a change stream of the resource was caught up: an empty read of the "+
			"stream, or the commit time of its last event.", []string{labelResource}, nil, metrics.ALPHA, "")

	// watchLagKnownDesc describes whether a change stream of a resource proved its lag at least once.
	watchLagKnownDesc = metrics.NewDesc("accelerator_health_storage_watch_lag_known",
		"1 when a change stream of the resource proved that it was caught up at least once, else 0.",
		[]string{labelResource}, nil, metrics.ALPHA, "")
)

// watchLags is the lag of the change streams of each resource of the process.
var watchLags = &lagCollector{proofs: map[string]time.Time{}}

// lagCollector gives the lag of the change streams of each resource when the registry gathers the metrics.
// NVSentinel: store-client/pkg/client/lagreporter.go: lagReporter
type lagCollector struct {
	metrics.BaseStableCollector

	// mu guards proofs.
	mu sync.Mutex

	// proofs holds the time of the last proof of each resource, or the zero time before the first proof.
	proofs map[string]time.Time
}

var _ metrics.StableCollector = &lagCollector{}

// DescribeWithStability implements metrics.StableCollector.
func (c *lagCollector) DescribeWithStability(ch chan<- *metrics.Desc) {
	ch <- watchLagDesc

	ch <- watchLagKnownDesc
}

// CollectWithStability implements metrics.StableCollector.
func (c *lagCollector) CollectWithStability(ch chan<- metrics.Metric) {
	now := time.Now()

	c.mu.Lock()
	defer c.mu.Unlock()

	for resource, proof := range c.proofs {
		if proof.IsZero() {
			ch <- metrics.NewLazyConstMetric(watchLagKnownDesc, metrics.GaugeValue, 0, resource)

			continue
		}

		lag := now.Sub(proof).Seconds()

		ch <- metrics.NewLazyConstMetric(watchLagKnownDesc, metrics.GaugeValue, 1, resource)

		ch <- metrics.NewLazyConstMetric(watchLagDesc, metrics.GaugeValue, lag, resource)
	}
}

// start records a resource whose change stream starts, with no proof yet when it has none.
func (c *lagCollector) start(resource string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.proofs[resource]; !ok {
		c.proofs[resource] = time.Time{}
	}
}

// prove records that a change stream of the resource was caught up at t. An earlier proof changes nothing.
func (c *lagCollector) prove(resource string, t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if t.After(c.proofs[resource]) {
		c.proofs[resource] = t
	}
}
