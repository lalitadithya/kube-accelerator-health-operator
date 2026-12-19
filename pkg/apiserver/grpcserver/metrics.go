package grpcserver

// This file is the metrics of the gRPC server, on /metrics of the apiserver: the standard server metrics of
// go-grpc-middleware, and the open connections. The scale tests of NVSentinel sized the replicas by their
// connections, and read the publish latency below 10 ms.

import (
	"context"
	"sync"

	grpcprom "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus"
	"google.golang.org/grpc/stats"
	"k8s.io/component-base/metrics"
	"k8s.io/component-base/metrics/legacyregistry"
)

// handlingBuckets are the buckets of grpc_server_handling_seconds, in seconds. They start at 0.5 ms, because a first
// bucket of 10 ms hides each distribution below it.
var handlingBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

var (
	// serverMetrics are the standard metrics of a gRPC server: grpc_server_started_total, grpc_server_handled_total
	// with the gRPC code, grpc_server_msg_received_total, grpc_server_msg_sent_total and
	// grpc_server_handling_seconds. One set serves each server of the process.
	serverMetrics = grpcprom.NewServerMetrics(grpcprom.WithServerHandlingTimeHistogram(
		grpcprom.WithHistogramBuckets(handlingBuckets)))

	// openConnections is the number of the open connections of the gRPC server.
	openConnections = metrics.NewGauge(&metrics.GaugeOpts{
		Namespace:      "accelerator_health",
		Subsystem:      "grpc",
		Name:           "open_connections",
		Help:           "The open connections of the gRPC server of the apiserver.",
		StabilityLevel: metrics.ALPHA,
	})

	registerMetrics sync.Once
)

// RegisterMetrics adds the metrics of the gRPC server to the registry of /metrics. A second call does nothing.
func RegisterMetrics() {
	registerMetrics.Do(func() {
		legacyregistry.RawMustRegister(serverMetrics)
		legacyregistry.MustRegister(openConnections)
	})
}

// connectionStats is a stats handler of the server that counts its open connections.
type connectionStats struct{}

var _ stats.Handler = connectionStats{}

// TagRPC returns ctx: the handler has no data for a call.
func (connectionStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

// HandleRPC does nothing: the server metrics count the calls.
func (connectionStats) HandleRPC(context.Context, stats.RPCStats) {}

// TagConn returns ctx: the handler has no data for a connection.
func (connectionStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

// HandleConn counts each connection that begins, and each connection that ends.
func (connectionStats) HandleConn(_ context.Context, s stats.ConnStats) {
	switch s.(type) {
	case *stats.ConnBegin:
		openConnections.Inc()
	case *stats.ConnEnd:
		openConnections.Dec()
	}
}
