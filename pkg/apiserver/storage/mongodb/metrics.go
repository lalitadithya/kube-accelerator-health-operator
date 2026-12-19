package mongodb

// This file is the metrics of the MongoDB driver, on /metrics of the apiserver. They show what only this driver knows:
// the wait for the write lock of a resource, which sets the write limit of a replica; the transactions that MongoDB
// runs again; the slots of the cluster times; the reasons of a 410 answer; and the lag and the ends of the change
// streams. The command and pool monitors of the client time each command, and the connections of the pool.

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

// The namespace, the subsystems and the resource label of the metrics of the driver.
const (
	metricsNamespace = "accelerator_health"
	subsystemStorage = "storage"
	subsystemMongoDB = "mongodb"
	labelResource    = "resource"
	labelReason      = "reason"
)

// The reasons of a 410 answer, in the metric tooOld.
const (
	tooOldNoSlot         = "no_slot"
	tooOldSnapshotWindow = "snapshot_window"
	tooOldNoClusterTime  = "no_cluster_time"
)

// The reasons of the end of a change stream, in the metric watchEnds.
const (
	endTooOld       = "too_old"
	endOpenFailed   = "open_failed"
	endClosedCursor = "closed_cursor"
	endNewCursor    = "new_cursor"
	endStreamError  = "stream_error"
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
	watchLagDesc = metrics.NewDesc("accelerator_health_storage_watch_lag_seconds",
		"The seconds since the last proof that a change stream of the resource was caught up: an empty read of the "+
			"stream, or the commit time of its last event.", []string{labelResource}, nil, metrics.ALPHA, "")
	watchLagKnownDesc = metrics.NewDesc("accelerator_health_storage_watch_lag_known",
		"1 when a change stream of the resource proved that it was caught up at least once, else 0.",
		[]string{labelResource}, nil, metrics.ALPHA, "")
)

// watchLags is the lag of the change streams of each resource of the process.
var watchLags = &lagCollector{proofs: map[string]time.Time{}}

// lagCollector gives the lag of the change streams of each resource when the registry gathers: the seconds since the
// last proof that a stream was caught up. Thus the lag grows while a stream or its consumer stops.
// NVSentinel: store-client/pkg/client/lagreporter.go: lagReporter
type lagCollector struct {
	metrics.BaseStableCollector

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
