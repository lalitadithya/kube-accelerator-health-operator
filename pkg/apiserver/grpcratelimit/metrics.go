package grpcratelimit

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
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
	refusals = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: "accelerator_health",
		Subsystem: "grpc",
		Name:      "rate_limit_refusals_total",
		Help: "The requests of the gRPC API that a limit refused, by limit and by the tier of the primary limit " +
			"(critical or info): a rate limit (primary or secondary) with ResourceExhausted, and the limit of calls " +
			"in flight (inflight) with Unavailable.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"limit", "tier"})

	// bucketCount is the number of the token buckets in memory, by limit and tier.
	bucketCount = metrics.NewGaugeVec(&metrics.GaugeOpts{
		Namespace: "accelerator_health",
		Subsystem: "grpc",
		Name:      "rate_limit_buckets",
		Help: "The token buckets of the rate limits of the gRPC API in memory, by limit and tier: one for each " +
			"node or impact with a recent request.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"limit", "tier"})

	// registerMetrics registers the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the rate limits to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(refusals, bucketCount)
	})
}
