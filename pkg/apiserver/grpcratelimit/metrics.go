package grpcratelimit

// This file is the metrics of the rate limits, on /metrics of the apiserver. Both limits answer ResourceExhausted, so
// each limit counts its own refusals. The buckets grow with the nodes and the impacts of the fleet, so a gauge shows
// their number.

import (
	"sync"

	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// The limits, in the labels of the metrics.
const (
	limitPrimary   = "primary"
	limitSecondary = "secondary"
)

var (
	// refusals counts the requests that a limit refused, by limit and tier. The secondary limit has no tier.
	refusals = metrics.NewCounterVec(&metrics.CounterOpts{
		Namespace: "accelerator_health",
		Subsystem: "grpc",
		Name:      "rate_limit_refusals_total",
		Help: "The requests of the gRPC API that a rate limit refused with ResourceExhausted, by limit (primary or " +
			"secondary) and by the tier of the primary limit (critical or info).",
		StabilityLevel: metrics.ALPHA,
	}, []string{"limit", "tier"})

	// bucketCount is the number of the token buckets in memory, by limit and tier: one bucket for each node or impact
	// with a recent request.
	bucketCount = metrics.NewGaugeVec(&metrics.GaugeOpts{
		Namespace: "accelerator_health",
		Subsystem: "grpc",
		Name:      "rate_limit_buckets",
		Help: "The token buckets of the rate limits of the gRPC API in memory, by limit and tier: one for each " +
			"node or impact with a recent request.",
		StabilityLevel: metrics.ALPHA,
	}, []string{"limit", "tier"})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the rate limits to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(refusals, bucketCount)
	})
}
