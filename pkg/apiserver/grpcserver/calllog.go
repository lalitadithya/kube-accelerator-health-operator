package grpcserver

// This file is the log of the gRPC calls: one line for each call, also for a call that an interceptor refuses. The
// line has the method, the caller, the gRPC code and the duration, and the trace ID of a sampled call.

import (
	"context"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/klog/v2"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// CallRecord is the data of one call that the log line of the call reads. The interceptors fill it while the call
// runs.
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

// CallRecordFromContext returns the record of the call of ctx, or nil when ctx comes from no call of the server. The
// authentication sets the caller in it.
func CallRecordFromContext(ctx context.Context) *CallRecord {
	record, _ := ctx.Value(callRecordKey{}).(*CallRecord)

	return record
}

// logCalls is the first interceptor of the server. After the call, it writes one line at the verbosity 2. The line has
// the method, the caller, the gRPC code and the duration, and the message of each code other than OK. A call that an
// interceptor refuses also has its line. The logger of a sampled call has the trace ID and the span ID, also for the
// logs of the handler.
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
