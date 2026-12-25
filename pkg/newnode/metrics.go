package newnode

import (
	"github.com/prometheus/client_golang/prometheus"
	"sigs.k8s.io/controller-runtime/pkg/metrics"
)

// The results of the end of a batch, which are the values of the label result of batchesEnded.
// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: StatusSuccess
const (
	// resultSuccess is an end that created or found the ValidationRequest, and marked its Nodes.
	resultSuccess = "success"
	// resultFailure is an end that failed, so the batch waits for the next try.
	resultFailure = "failure"
)

var (
	// batchesEnded counts the tries to end a batch of new nodes with a ValidationRequest, by result.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: NewNodeValidationBatchesTotal
	batchesEnded = prometheus.NewCounterVec(
		prometheus.CounterOpts{
			Name: "accelerator_health_new_node_batches_total",
			Help: "The tries to end a batch of new nodes with a ValidationRequest, by result: success or failure.",
		},
		[]string{"result"},
	)

	// batchSize is the number of nodes of the ValidationRequest of each batch of new nodes.
	// NVSentinel: lifecycle-manager/pkg/metrics/metrics.go: NewNodeValidationBatchSize
	batchSize = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "accelerator_health_new_node_batch_size",
		Help:    "The number of nodes of the ValidationRequest of each batch of new nodes.",
		Buckets: prometheus.ExponentialBuckets(1, 2, 8),
	})
)

// init registers the metrics of the batches of new nodes, with each result at 0.
func init() {
	metrics.Registry.MustRegister(batchesEnded, batchSize)

	batchesEnded.WithLabelValues(resultSuccess)
	batchesEnded.WithLabelValues(resultFailure)
}
