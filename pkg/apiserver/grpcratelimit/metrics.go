package grpcratelimit

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

const (
	// metricsNamespace is the namespace of the metrics of the package.
	metricsNamespace = "accelerator_health"
	// metricsSubsystem is the subsystem of the metrics of the package.
	metricsSubsystem = "grpc"
	// labelLimit is the label of the limit.
	labelLimit = "limit"
	// labelTier is the label of the tier of the primary limit.
	labelTier = "tier"
)

// The limits, in the labels of the metrics.
const (
	// limitPrimary is the label of the primary limits.
	limitPrimary = "primary"
	// limitSecondary is the label of the secondary limits.
	limitSecondary = "secondary"
	// limitInFlight is the label of the limit of calls in flight.
	limitInFlight = "inflight"
)

var (
	// refusals counts the requests that a limit refused, by limit and tier. Only the primary limit has a tier.
	refusals = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: metricsSubsystem,
			Name:      "rate_limit_refusals_total",
			Help: "The requests of the gRPC API that a limit refused, by limit and by the tier of the primary limit " +
				"(critical or info): a rate limit (primary or secondary) with ResourceExhausted, and the limit of calls " +
				"in flight (inflight) with Unavailable.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelLimit, labelTier},
	)

	// bucketCount is the number of the token buckets in memory, by limit and tier.
	bucketCount = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace: metricsNamespace,
			Subsystem: metricsSubsystem,
			Name:      "rate_limit_buckets",
			Help: "The token buckets of the rate limits of the gRPC API in memory, by limit and tier: one for each " +
				"node or impact with a recent request.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelLimit, labelTier},
	)

	// limitEnabled is the state of each limit: 1 when the limit is on, else 0.
	limitEnabled = metrics.NewGaugeVec(
		&metrics.GaugeOpts{
			Namespace:      metricsNamespace,
			Subsystem:      metricsSubsystem,
			Name:           "rate_limit_enabled",
			Help:           "The state of each limit of the gRPC API: 1 when the limit is on, and 0 when it is off.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{labelLimit},
	)

	// registerMetrics registers the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the limits to /metrics, each limit and tier at 0 and off; later calls do nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(refusals, bucketCount, limitEnabled)

		refusals.WithLabelValues(limitPrimary, string(criticalTier))
		refusals.WithLabelValues(limitPrimary, string(infoTier))
		refusals.WithLabelValues(limitSecondary, "")
		refusals.WithLabelValues(limitInFlight, "")
		bucketCount.WithLabelValues(limitPrimary, string(criticalTier))
		bucketCount.WithLabelValues(limitPrimary, string(infoTier))
		bucketCount.WithLabelValues(limitSecondary, "")
		limitEnabled.WithLabelValues(limitPrimary)
		limitEnabled.WithLabelValues(limitSecondary)
		limitEnabled.WithLabelValues(limitInFlight)
	})
}
