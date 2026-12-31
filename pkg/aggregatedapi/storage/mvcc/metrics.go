package mvcc

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
	sharedtypes "github.com/lalitadithya/kube-accelerator-health-operator/pkg/types"
)

// requestBuckets are the buckets of the duration of a request of a driver, in seconds, from 0.5 ms to 30 s.
var requestBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// lockWaitBuckets are the buckets of the wait of a group of writes for its lock, in seconds, from 0.1 ms to 30 s.
var lockWaitBuckets = []float64{
	0.0001,
	0.00025,
	0.0005,
	0.001,
	0.0025,
	0.005,
	0.01,
	0.025,
	0.05,
	0.1,
	0.25,
	0.5,
	1,
	2.5,
	5,
	10,
	30,
}

var (
	// requestDuration is the duration of each request of a driver, by resource and operation.
	requestDuration = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemStorage,
			Name:      "request_duration_seconds",
			Help: "The duration of the requests of the storage of the apiserver, by resource and operation: get, " +
				"range, revision or write.",
			Buckets:        requestBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource, "operation"},
	)

	// requestErrors counts the requests of a driver that failed, by resource, operation and error.
	requestErrors = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemStorage,
			Name:      "request_errors_total",
			Help: "The requests of the storage of the apiserver that failed, by resource, operation and error: " +
				"conflict, too_old, future_revision or other.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource, "operation", "error"},
	)

	// lockWait is the wait of a group of writes for the lock that orders the groups of all the replicas.
	lockWait = metrics.NewHistogramVec(
		&metrics.HistogramOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemStorage,
			Name:      "lock_wait_seconds",
			Help: "The wait of a group of writes of a resource for the lock that orders the groups of the replicas: " +
				"the row lock of the revision counter in PostgreSQL, or the lock of the resource in Valkey.",
			Buckets:        lockWaitBuckets,
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// lastRevision is the last revision that the storage of a resource wrote or read.
	lastRevision = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      sharedtypes.MetricsNamespace,
			Subsystem:      sharedtypes.MetricsSubsystemStorage,
			Name:           "revision",
			Help:           "The last revision that the storage wrote or read, by resource.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// watchEnds counts the watches of a driver that ended with an error, by reason.
	// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: resumeTokenRecoveries
	// NVSentinel: store-client/pkg/datastore/providers/mongodb/watcher/watch_store.go: changeStreamReopens
	watchEnds = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemStorage,
			Name:      "watch_ends_total",
			Help: "The watches of the storage that ended with an error, by resource and reason. MongoDB: too_old, " +
				"open_failed, closed_cursor, new_cursor or stream_error. PostgreSQL: too_old, open_failed or " +
				"connection_lost. The watch cache, or the client of a watch of the reports, then lists again.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource, "reason"},
	)

	// watchProofTime is the time of the last proof that a watch of a resource was caught up.
	// NVSentinel: store-client/pkg/client/lagreporter.go: lagCollector
	watchProofTime = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace: sharedtypes.MetricsNamespace,
			Subsystem: sharedtypes.MetricsSubsystemStorage,
			Name:      "watch_proof_time_seconds",
			Help: "The Unix time of the last proof that a watch of the resource was caught up: a read with no later " +
				"event, the commit time of its last event, or a ping of an idle LISTEN connection of PostgreSQL. 0 " +
				"before the first proof of a watch.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{sharedtypes.MetricsLabelResource},
	)

	// registerMetrics runs the registration of the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the storage to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(
			requestDuration,
			requestErrors,
			lockWait,
			lastRevision,
			watchEnds,
			watchProofTime,
		)
	})
}

// ObserveLockWait records the wait of a group of writes of the resource for the lock that orders the groups.
func ObserveLockWait(resource string, start time.Time) {
	lockWait.WithLabelValues(resource).Observe(time.Since(start).Seconds())
}

// RecordRevision records the last revision that the storage of the resource wrote or read.
func RecordRevision(resource string, revision int64) {
	lastRevision.WithLabelValues(resource).Set(float64(revision))
}

// RegisterWatchEnds adds the series of the watch ends of the resource at 0, one series for each reason.
func RegisterWatchEnds(resource string, reasons ...string) {
	for _, reason := range reasons {
		watchEnds.WithLabelValues(resource, reason)
	}
}

// CountWatchEnd counts a watch of the resource that ended with an error, by reason.
func CountWatchEnd(resource, reason string) {
	watchEnds.WithLabelValues(resource, reason).Inc()
}

// WatchProof returns the gauge of the time of the last proof that a watch of the resource was caught up.
func WatchProof(resource string) metrics.GaugeMetric {
	return watchProofTime.WithLabelValues(resource)
}

// errorKind returns the label of the error of a request of a driver.
func errorKind(err error) string {
	switch {
	case errors.Is(err, sharederrors.ErrConflict):
		return errorConflict
	case errors.Is(err, sharederrors.ErrTooOld):
		return sharedtypes.MetricsValueTooOld
	case errors.Is(err, sharederrors.ErrFutureRevision):
		return errorFutureRevision
	default:
		return errorOther
	}
}

// instrumented is a Driver that records the duration and the errors of each request of the driver that it holds.
type instrumented struct {
	Driver

	// resource is the resource of the driver, in the labels of the metrics.
	resource string
}

// instrument returns driver with the metrics of its requests, for the resource, with each error series at 0.
func instrument(driver Driver, resource schema.GroupResource) Driver {
	RegisterMetrics()

	for _, operation := range []string{operationGet, operationRange, operationRevision, operationWrite} {
		for _, kind := range []string{errorConflict, sharedtypes.MetricsValueTooOld, errorFutureRevision, errorOther} {
			requestErrors.WithLabelValues(resource.String(), operation, kind)
		}
	}

	return &instrumented{Driver: driver, resource: resource.String()}
}

// observe records the duration of a request of the operation from start, and its error.
func (d *instrumented) observe(operation string, start time.Time, err error) {
	requestDuration.WithLabelValues(d.resource, operation).Observe(time.Since(start).Seconds())

	if err != nil {
		requestErrors.WithLabelValues(d.resource, operation, errorKind(err)).Inc()
	}
}

// Get implements Driver.
func (d *instrumented) Get(ctx context.Context, key string) (*Entry, int64, error) {
	start := time.Now()
	entry, revision, err := d.Driver.Get(ctx, key)
	d.observe(operationGet, start, err)

	return entry, revision, err
}

// Range implements Driver.
func (d *instrumented) Range(ctx context.Context, request RangeRequest) (*RangeResponse, error) {
	start := time.Now()
	response, err := d.Driver.Range(ctx, request)
	d.observe(operationRange, start, err)

	return response, err
}

// Revision implements Driver.
func (d *instrumented) Revision(ctx context.Context) (int64, error) {
	start := time.Now()
	revision, err := d.Driver.Revision(ctx)
	d.observe(operationRevision, start, err)

	return revision, err
}

// Write implements Driver.
func (d *instrumented) Write(ctx context.Context, key string, value []byte, expected int64) (int64, error) {
	start := time.Now()
	revision, err := d.Driver.Write(ctx, key, value, expected)
	d.observe(operationWrite, start, err)

	return revision, err
}
