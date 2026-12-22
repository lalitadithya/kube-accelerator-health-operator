package mapper

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

var (
	// readFailures counts the reads of the kubelet that failed.
	// NVSentinel: pod-device-mapper/metrics.go: podMapperMetrics.failures
	readFailures = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "accelerator_health_pod_device_mapper_read_failures_total",
		Help: "The reads of the kubelet and of the ResourceSlices of the node that failed.",
	})

	// lastReadSuccess is the time of the last read of the kubelet that succeeded.
	// NVSentinel: pod-device-mapper/metrics.go: podMapperMetrics.lastSuccess
	lastReadSuccess = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "accelerator_health_pod_device_mapper_last_read_success_time_seconds",
		Help: "The Unix time of the last read of the kubelet that succeeded, or 0 before the first one.",
	})
)

// init registers the metrics of the mapper.
func init() {
	metrics.Registry.MustRegister(readFailures, lastReadSuccess)
}
