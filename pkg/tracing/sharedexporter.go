package tracing

import (
	"context"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// sharedExporter is the exporter of a tracer provider that shares it with the provider that shuts it down.
type sharedExporter struct {
	// SpanExporter exports the spans.
	sdktrace.SpanExporter
}

// Shutdown implements sdktrace.SpanExporter: it leaves the exporter open for the provider that shuts it down.
func (sharedExporter) Shutdown(context.Context) error {
	return nil
}
