package grpcauth

import (
	"sync"

	"google.golang.org/grpc/codes"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

const (
	// metricsNamespace is the namespace of the metrics of the package.
	metricsNamespace = "accelerator_health"
	// metricsSubsystem is the subsystem of the metrics of the package.
	metricsSubsystem = "grpc"
)

// The results of a read of the cache of the verdicts, in the metric tokenCacheRequests.
const (
	// cacheHit is a read that finds a verdict.
	cacheHit = "hit"
	// cacheMiss is a read that finds no verdict.
	cacheMiss = "miss"
)

var (
	// authDecisions counts the authorized requests by the subresource of incidents that allows them.
	// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: authDecisions
	authDecisions = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: metricsNamespace,
			Subsystem: metricsSubsystem,
			Name:      "auth_decisions_total",
			Help: "The requests that the gRPC API authorized, by the subresource of incidents that allows them: " +
				"self-info, self-all or any-all.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"subresource"},
	)

	// authRefusals counts the requests that the authentication or the authorization refused, by gRPC code.
	// NVSentinel: platform-connectors/pkg/auth/nodebinding.go: authViolations
	authRefusals = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      metricsSubsystem,
			Name:           "auth_refusals_total",
			Help:           "The requests that the authentication or the authorization of the gRPC API refused, by gRPC code.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"code"},
	)

	// tokenCacheRequests counts the reads of the cache of the verdicts, by result: hit or miss.
	tokenCacheRequests = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace:      metricsNamespace,
			Subsystem:      metricsSubsystem,
			Name:           "token_cache_requests_total",
			Help:           "The reads of the cache of the token verdicts of the gRPC API, by result: hit or miss.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"result"},
	)

	// registerMetrics registers the metrics once.
	registerMetrics sync.Once
)

// RegisterMetrics registers the metrics, and sets each subresource, cache result and refusal code to 0, once.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(authDecisions, authRefusals, tokenCacheRequests)

		for _, subresource := range []Subresource{SubresourceSelfInfo, SubresourceSelfAll, SubresourceAnyAll} {
			authDecisions.WithLabelValues(string(subresource))
		}

		for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument} {
			authRefusals.WithLabelValues(code.String())
		}

		for _, result := range []string{cacheHit, cacheMiss} {
			tokenCacheRequests.WithLabelValues(result)
		}
	})
}
