package server

import (
	"slices"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"

	incidentaudit "github.com/lalitadithya/kube-accelerator-health-operator/pkg/incident/audit"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// completedConfig holds the Config after Complete.
type completedConfig struct {
	*Config
}

// New returns a Server for the configuration. The services register on it before it runs.
func (c completedConfig) New() *Server {
	RegisterMetrics()

	interceptors := []grpc.UnaryServerInterceptor{
		serverMetrics.UnaryServerInterceptor(),
		logCalls,
	}

	if c.AuditPolicy != nil {
		interceptors = append(interceptors, incidentaudit.NewInterceptor(c.AuditPolicy, c.AuditSink))
	}

	interceptors = append(interceptors, c.UnaryInterceptors...)

	options := append(
		slices.Clone(c.SecureServing.ServerOptions),
		grpc.ChainUnaryInterceptor(interceptors...),
		grpc.StatsHandler(connectionStats{}),
		grpc.InTapHandle(c.InTapHandle),
	)

	if c.TracerProvider != nil {
		tracingHandler := otelgrpc.NewServerHandler(
			otelgrpc.WithTracerProvider(c.TracerProvider),
			otelgrpc.WithPropagators(tracing.Propagator()),
			otelgrpc.WithPublicEndpoint(),
		)
		options = append(options, grpc.StatsHandler(tracingHandler))
	}

	return &Server{
		grpcServer:    grpc.NewServer(options...),
		secureServing: c.SecureServing,
		background:    slices.Clone(c.SecureServing.Background),
	}
}
