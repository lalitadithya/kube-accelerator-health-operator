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

// CallRecord is the data of one call that the interceptors fill, for the log line of the call.
type CallRecord struct {
	// Caller is the username of the authenticated caller, or empty when the authentication did not end.
	Caller string
}

// callRecordKey is the context key of the CallRecord of a call.
type callRecordKey struct{}

// ContextWithCallRecord returns a copy of ctx with the record of a call. The log of the calls gives each call a record.
func ContextWithCallRecord(ctx context.Context, record *CallRecord) context.Context {
	return context.WithValue(ctx, callRecordKey{}, record)
}

// CallRecordFromContext returns the record of the call of ctx, or nil when ctx comes from no call of the server.
func CallRecordFromContext(ctx context.Context) *CallRecord {
	record, _ := ctx.Value(callRecordKey{}).(*CallRecord)

	return record
}

// logCalls is an interceptor that writes a line for each call, and puts the trace ID of a sampled call in its logger.
func logCalls(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
	start := time.Now()
	record := &CallRecord{}
	ctx = tracing.WithSpan(ctx)

	resp, err := handler(ContextWithCallRecord(ctx, record), req)

	logger := klog.FromContext(ctx).V(2)
	if logger.Enabled() {
		result := status.Convert(err)
		keysAndValues := []any{"method", info.FullMethod, "caller", record.Caller, "code", result.Code().String(),
			"duration", time.Since(start)}

		if result.Code() != codes.OK {
			keysAndValues = append(keysAndValues, "message", result.Message())
		}

		logger.Info("gRPC call", keysAndValues...)
	}

	return resp, err
}
