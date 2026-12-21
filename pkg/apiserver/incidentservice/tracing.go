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

// writeChange describes the change of a write in the attributes of its span.
type writeChange struct {
	// created tells that the write creates the Incident.
	created bool
	// kept, dropped and impacts count the kept and the dropped incidents, and the changed impacts.
	kept, dropped, impacts int
}

// traced runs write, the create or the update of incident, in the span of the write, with the span in the annotation.
func (s *IncidentService) traced(ctx context.Context, incident *v1alpha1.Incident, change writeChange,
	write func(context.Context) error) error {
	options := []trace.SpanStartOption{trace.WithAttributes(
		attribute.String("k8s.node.name", v1alpha1.NodeName(&incident.Spec)),
		attribute.Bool("incident.created", change.created),
		attribute.Int("incident.kept", change.kept),
		attribute.Int("incident.dropped", change.dropped),
		attribute.Int("incident.changed_impacts", change.impacts))}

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
	defer span.End()

	tracing.SetAnnotation(ctx, incident)

	if err := write(ctx); err != nil {
		span.SetStatus(codes.Error, err.Error())

		return err
	}

	span.SetAttributes(attribute.Int64("incident.generation", incident.Generation))

	return nil
}
