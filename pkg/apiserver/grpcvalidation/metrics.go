package grpcvalidation

import (
	"sync"

	"google.golang.org/grpc/codes"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

var (
	// refusals counts the requests that the validation refused, by gRPC code.
	refusals = metrics.NewCounterVec(
		&metrics.CounterOpts{
			Namespace: "accelerator_health",
			Subsystem: "grpc",
			Name:      "validation_refusals_total",
			Help: "The requests of the gRPC API that the validation refused, by gRPC code: InvalidArgument, " +
				"Unimplemented for a node group, or PermissionDenied for an incident that is not INFO from a caller " +
				"with only self-info.",
			StabilityLevel: metrics.ALPHA,
		},
		[]string{"code"},
	)

	// registerMetrics registers the metric once.
	registerMetrics sync.Once
)

// RegisterMetrics adds the metric of the validation to the registry of /metrics, with each code at 0, once.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.MustRegister(refusals)

		for _, code := range []codes.Code{codes.InvalidArgument, codes.Unimplemented, codes.PermissionDenied} {
			refusals.WithLabelValues(code.String())
		}
	})
}
