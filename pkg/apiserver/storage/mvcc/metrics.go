package mvcc

// This file is the metrics of the storage, on /metrics of the apiserver. A decorator of each driver times the requests
// of the driver, so that each backend gets the metrics. The store also records the list, decode and event metrics of
// k8s.io/apiserver, as the etcd3 store does. It does not record the metrics with etcd in their name.

import (
	"context"
	"errors"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The operations of a driver, in the labels of the metrics.
const (
	operationGet      = "get"
	operationRange    = "range"
	operationRevision = "revision"
	operationWrite    = "write"
)

// requestBuckets are the buckets of the duration of a request of a driver, in seconds, from 0.5 ms to 30 s.
var requestBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

var (
	// requestDuration is the duration of each request of a driver, by resource and operation.
	requestDuration = metrics.NewHistogramVec(&metrics.HistogramOpts{
		Namespace: "accelerator_health",
		Subsystem: "storage",
		Name:      "request_duration_seconds",
		Help: "The duration of the requests of the storage of the apiserver, by resource and operation: get, range, " +
			"revision or write.",
		Buckets:        requestBuckets,
		StabilityLevel: metrics.ALPHA,
	}, []string{"resource", "operation"})

	// requestErrors counts the requests of a driver that failed, by resource, operation and error.
	requestErrors = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: "accelerator_health",
		Subsystem: "storage",
		Name:      "request_errors_total",
		Help: "The requests of the storage of the apiserver that failed, by resource, operation and error: " +
			"conflict, too_old, future_revision or other.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"resource", "operation", "error"})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the storage to the registry of /metrics. A second call does nothing. The generic
// server registers the metrics of k8s.io/apiserver.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(requestDuration, requestErrors)
	})
}

// backendNamer is a driver that names its backend, such as mongodb.
type backendNamer interface {
	Backend() string
}

// backendOf returns the name of the backend of driver for the list metrics, or mvcc when the driver names none.
func backendOf(driver Driver) string {
	if named, ok := driver.(backendNamer); ok {
		return named.Backend()
	}

	return "mvcc"
}

// errorKind returns the label of the error of a request of a driver.
func errorKind(err error) string {
	switch {
	case errors.Is(err, ErrConflict):
		return "conflict"
	case errors.Is(err, ErrTooOld):
		return "too_old"
	case errors.Is(err, ErrFutureRevision):
		return "future_revision"
	default:
		return "other"
	}
}

// instrumented is a Driver that records the duration and the errors of each request of the driver that it holds.
type instrumented struct {
	Driver

	resource string
}

// instrument returns driver with the metrics of its requests, for the resource.
func instrument(driver Driver, resource schema.GroupResource) Driver {
	RegisterMetrics()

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

// Backend returns the name of the backend of the driver that d holds.
func (d *instrumented) Backend() string {
	return backendOf(d.Driver)
}

// Revision implements Driver.
func (d *instrumented) Revision(ctx context.Context) (int64, error) {
	start := time.Now()
	revision, err := d.Driver.Revision(ctx)
	d.observe(operationRevision, start, err)

	return revision, err
}

// Write implements Driver.
func (d *instrumented) Write(ctx context.Context, key string, value []byte, expected int64,
	previous Previous) (int64, error) {
	start := time.Now()
	revision, err := d.Driver.Write(ctx, key, value, expected, previous)
	d.observe(operationWrite, start, err)

	return revision, err
}
