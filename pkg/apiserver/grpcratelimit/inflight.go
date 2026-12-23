package grpcratelimit

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/grpcauth"
)

// DefaultMaxCallsInFlight is the default limit of the calls that each replica runs at one time.
const DefaultMaxCallsInFlight = 500

// NewInFlightInterceptor returns an interceptor that refuses a bad token, and runs at most limit calls at one time.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/filters/maxinflight.go: WithMaxInFlightLimit
func NewInFlightInterceptor(limit int) grpc.UnaryServerInterceptor {
	RegisterMetrics()
	grpcauth.RegisterMetrics()
	limitEnabled.WithLabelValues(limitInFlight).Set(1)

	slots := make(chan struct{}, limit)

	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := grpcauth.CheckToken(ctx); err != nil {
			return nil, err
		}

		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()

			return handler(ctx, req)
		default:
			refusals.WithLabelValues(limitInFlight, "").Inc()

			return nil, status.Errorf(codes.Unavailable, "the apiserver runs %d calls, its limit of calls in flight; "+
				"send the call again", limit)
		}
	}
}
