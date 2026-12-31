package server

import (
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/tap"
	kubeaudit "k8s.io/apiserver/pkg/audit"
)

// Config is the configuration of a Server.
// NVSentinel: platform-connectors/pkg/bootstrap/run.go: Spec
type Config struct {
	// SecureServing holds the listener and the options of its connections.
	SecureServing *SecureServingInfo

	// InTapHandle decides on each call before gRPC reads its request.
	InTapHandle tap.ServerInHandle

	// UnaryInterceptors run in order before the handler of each request, after the metrics, the log and the audit.
	UnaryInterceptors []grpc.UnaryServerInterceptor

	// AuditPolicy decides the level of the audit event of each call, or is nil for no audit.
	AuditPolicy kubeaudit.PolicyRuleEvaluator

	// AuditSink receives the audit event of each call.
	AuditSink kubeaudit.Sink

	// TracerProvider starts the span of each call, before the interceptors. Nil starts no span.
	TracerProvider trace.TracerProvider
}

// Complete returns the Config as a CompletedConfig, which New needs.
func (c *Config) Complete() CompletedConfig {
	return CompletedConfig{&completedConfig{c}}
}
