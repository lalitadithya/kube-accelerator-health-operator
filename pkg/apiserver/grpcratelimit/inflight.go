package grpcratelimit

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/tap"
)

// DefaultMaxCallsInFlight is the default limit of the calls that each replica runs at one time.
const DefaultMaxCallsInFlight = 500

// NewInFlightTap returns a tap handle that refuses a call over limit with ResourceExhausted, before gRPC reads it.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/filters/maxinflight.go: WithMaxInFlightLimit
func NewInFlightTap(limit int) tap.ServerInHandle {
	RegisterMetrics()
	limitEnabled.WithLabelValues(limitInFlight).Set(1)

	slots := make(chan struct{}, limit)
	release := func() { <-slots }

	return func(ctx context.Context, _ *tap.Info) (context.Context, error) {
		select {
		case slots <- struct{}{}:
			context.AfterFunc(ctx, release)

			return ctx, nil
		default:
			refusals.WithLabelValues(limitInFlight, "").Inc()

			return ctx, status.Errorf(
				codes.ResourceExhausted,
				"the apiserver runs %d calls, its limit of calls in flight",
				limit,
			)
		}
	}
}
