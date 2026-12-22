package incidentservice

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// WriteSpanName is the name of the span of a write of an Incident, which the root sampler always samples.
const WriteSpanName = "incidentservice.write"

// tracerName is the name of the tracer of the service.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/apiserver/incidentservice"

// noTracer starts spans that record nothing, and that keep the span context of their parent.
var noTracer = noop.NewTracerProvider().Tracer(tracerName)

// Option sets an option of an IncidentService.
type Option func(*IncidentService)

// WithTracerProvider sets the tracer provider of the spans of the writes.
func WithTracerProvider(provider trace.TracerProvider) Option {
	return func(s *IncidentService) {
		s.tracer = provider.Tracer(tracerName)
	}
}

// startWrite starts the span of the applies of a call, and puts its context into the annotation of the Incident.
func (s *IncidentService) startWrite(ctx context.Context, incident *v1alpha1.Incident,
	created bool) (context.Context, trace.Span) {
	options := []trace.SpanStartOption{trace.WithAttributes(
		attribute.String("k8s.node.name", v1alpha1.NodeName(&incident.Spec)),
		attribute.Bool("incident.created", created))}

	if before := tracing.SpanContextOf(incident); before.IsValid() {
		options = append(options, trace.WithLinks(trace.Link{SpanContext: before}))
	}

	if report := trace.SpanContextFromContext(ctx); !report.IsSampled() {
		options = append(options, trace.WithNewRoot())

		if report.IsValid() {
			options = append(options, trace.WithLinks(trace.Link{SpanContext: report}))
		}
	}

	ctx, span := s.tracer.Start(ctx, WriteSpanName, options...)
	tracing.SetAnnotation(ctx, incident)

	return ctx, span
}

// endWrite ends the span of the applies: with their error, or with the generation that they made.
func (s *IncidentService) endWrite(span trace.Span, incident *v1alpha1.Incident, err error) {
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	} else {
		span.SetAttributes(attribute.Int64("incident.generation", incident.Generation))
	}

	span.End()
}
