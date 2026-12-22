package grpcserver

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// logCalls is an interceptor that writes a line for each call, and puts the trace ID of a sampled call in its logger.
func logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	ctx = tracing.WithSpan(ctx)

	resp, err := handler(ctx, req)

	logger := klog.FromContext(ctx).V(2)
	if logger.Enabled() {
		result := status.Convert(err)
		keysAndValues := []any{"method", info.FullMethod, "code", result.Code().String(), "duration", time.Since(start)}

		if result.Code() != codes.OK {
			keysAndValues = append(keysAndValues, "message", result.Message())
		}

		logger.Info("gRPC call", keysAndValues...)
	}

	return resp, err
}
