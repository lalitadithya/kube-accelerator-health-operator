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

// The log verbosities of the line of a call.
const (
	// failedCallVerbosity is the verbosity of the line of a call that fails.
	failedCallVerbosity = 2
	// callVerbosity is the verbosity of the line of a call that succeeds.
	callVerbosity = 4
)

// logCalls is an interceptor that writes a line for each call, and puts the trace ID of a traced call in its logger.
func logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	ctx = tracing.WithSpan(ctx)

	resp, err := handler(ctx, req)

	verbosity := callVerbosity
	if err != nil {
		verbosity = failedCallVerbosity
	}

	logger := klog.FromContext(ctx).V(verbosity)
	if !logger.Enabled() {
		return resp, err
	}

	result := status.Convert(err)
	keysAndValues := []any{"method", info.FullMethod, "code", result.Code().String(), "duration", time.Since(start)}

	if result.Code() != codes.OK {
		keysAndValues = append(keysAndValues, "message", result.Message())
	}

	logger.Info("gRPC call", keysAndValues...)

	return resp, err
}
