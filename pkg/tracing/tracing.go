package tracing

import (
	"context"
	"fmt"
	"os"

	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"k8s.io/apiserver/pkg/apis/apiserver"
	"k8s.io/apiserver/pkg/apis/apiserver/install"
	componenttracing "k8s.io/component-base/tracing"
	tracingapi "k8s.io/component-base/tracing/api/v1"
	"k8s.io/klog/v2"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	productversion "github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// Annotation is the annotation of an object that holds a W3C trace context.
const Annotation = incidentv1alpha1.TraceparentAnnotation

// traceparent is the key of the W3C trace context in a carrier.
const traceparent = "traceparent"

// traceContext is the propagator of the annotation and of the headers of the gRPC API: W3C TraceContext only.
var traceContext = propagation.TraceContext{}

// codecs decode the TracingConfiguration of a file, in each version of the group apiserver.config.k8s.io.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	install.Install(scheme)

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// ReadConfiguration reads and checks the TracingConfiguration of the file at path, or returns nil for an empty path.
// Kubernetes: staging/src/k8s.io/apiserver/pkg/server/options/tracing.go: ReadTracingConfiguration
func ReadConfiguration(path string) (*tracingapi.TracingConfiguration, error) {
	if path == "" {
		return nil, nil
	}

	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read the tracing configuration %s: %w", path, err)
	}

	config := &apiserver.TracingConfiguration{}
	if err := runtime.DecodeInto(codecs.UniversalDecoder(), data, config); err != nil {
		return nil, fmt.Errorf("failed to decode the tracing configuration %s: %w", path, err)
	}

	errs := tracingapi.ValidateTracingConfiguration(&config.TracingConfiguration, nil, field.NewPath("tracing"))
	if len(errs) > 0 {
		return nil, fmt.Errorf("failed to validate the tracing configuration %s: %w", path, errs.ToAggregate())
	}

	return &config.TracingConfiguration, nil
}

// RootSampler returns the sampler of a provider that starts traces: always for a root named in always, else the rate.
func RootSampler(config *tracingapi.TracingConfiguration, always ...string) sdktrace.Sampler {
	return sdktrace.ParentBased(newRootSampler(config, always...))
}

// PassSampler returns the sampler of the passes: as RootSampler, but a root with a link is sampled as its link.
func PassSampler(config *tracingapi.TracingConfiguration, always ...string) sdktrace.Sampler {
	return sdktrace.ParentBased(linkSampler{roots: newRootSampler(config, always...)})
}

// newRootSampler returns the sampler of the roots: always for a root named in always, else the rate of config.
func newRootSampler(config *tracingapi.TracingConfiguration, always ...string) rootSampler {
	rate := sdktrace.NeverSample()

	hasRate := config != nil && config.SamplingRatePerMillion != nil && *config.SamplingRatePerMillion > 0
	if hasRate {
		rate = sdktrace.TraceIDRatioBased(float64(*config.SamplingRatePerMillion) / float64(1000000))
	}

	return rootSampler{rate: rate, always: sets.New(always...)}
}

// ChildSampler returns the sampler of a provider that starts no trace and records a span only under a sampled parent.
func ChildSampler() sdktrace.Sampler {
	return sdktrace.ParentBased(sdktrace.NeverSample())
}

// rootSampler samples the root spans with the names of always, and the other root spans at the rate.
type rootSampler struct {
	// rate samples the root spans with the other names.
	rate sdktrace.Sampler
	// always holds the names of the root spans that the sampler always samples.
	always sets.Set[string]
}

// ShouldSample implements sdktrace.Sampler.
func (s rootSampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if s.always.Has(parameters.Name) {
		return sdktrace.AlwaysSample().ShouldSample(parameters)
	}

	return s.rate.ShouldSample(parameters)
}

// Description implements sdktrace.Sampler.
func (s rootSampler) Description() string {
	return fmt.Sprintf("RootSampler{always=%v,rate=%s}", sets.List(s.always), s.rate.Description())
}

// linkSampler samples a root with a link, the pass of a resync, as its first link, and the other roots with roots.
type linkSampler struct {
	// roots samples the roots with no link.
	roots sdktrace.Sampler
}

// ShouldSample implements sdktrace.Sampler.
func (s linkSampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if len(parameters.Links) == 0 {
		return s.roots.ShouldSample(parameters)
	}

	if parameters.Links[0].SpanContext.IsSampled() {
		return sdktrace.AlwaysSample().ShouldSample(parameters)
	}

	return sdktrace.NeverSample().ShouldSample(parameters)
}

// Description implements sdktrace.Sampler.
func (s linkSampler) Description() string {
	return fmt.Sprintf("PassSampler{link,%s}", s.roots.Description())
}

// NewExporter returns the exporter of the spans to the collector of config, or nil with no config.
// Kubernetes: staging/src/k8s.io/component-base/tracing/utils.go: NewProvider
func NewExporter(ctx context.Context, config *tracingapi.TracingConfiguration) (sdktrace.SpanExporter, error) {
	if config == nil {
		return nil, nil
	}

	options := []otlptracegrpc.Option{otlptracegrpc.WithInsecure()}
	if config.Endpoint != nil {
		options = append(options, otlptracegrpc.WithEndpoint(*config.Endpoint))
	}

	exporter, err := otlptracegrpc.New(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create the exporter of the spans: %w", err)
	}

	return exporter, nil
}

// Shared returns the exporter for a second tracer provider, whose Shutdown leaves the exporter open.
func Shared(exporter sdktrace.SpanExporter) sdktrace.SpanExporter {
	if exporter == nil {
		return nil
	}

	return sharedExporter{exporter}
}

// sharedExporter is the exporter of a tracer provider that shares it with the provider that shuts it down.
type sharedExporter struct {
	// SpanExporter exports the spans.
	sdktrace.SpanExporter
}

// Shutdown implements sdktrace.SpanExporter: it leaves the exporter open for the provider that shuts it down.
func (sharedExporter) Shutdown(context.Context) error {
	return nil
}

// NewProvider returns a tracer provider of the process service on the exporter, or a no-op one with no exporter.
// Kubernetes: staging/src/k8s.io/component-base/tracing/utils.go: NewProvider
func NewProvider(
	ctx context.Context,
	exporter sdktrace.SpanExporter,
	service string,
	sampler sdktrace.Sampler,
) (componenttracing.TracerProvider, error) {
	if exporter == nil {
		return componenttracing.NewNoopTracerProvider(), nil
	}

	serviceResource, err := resource.New(
		ctx,
		resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceName(service), semconv.ServiceVersion(productversion.Get())),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create the resource of the spans: %w", err)
	}

	return sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sampler),
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(serviceResource),
	), nil
}

// Propagator returns the propagator of the trace context on the HTTP and gRPC calls: W3C TraceContext.
func Propagator() propagation.TextMapPropagator {
	return traceContext
}

// SpanContextOf returns the span context of the annotation of obj, which is not valid with no valid annotation.
func SpanContextOf(obj metav1.Object) trace.SpanContext {
	value := obj.GetAnnotations()[Annotation]
	if value == "" {
		return trace.SpanContext{}
	}

	ctx := traceContext.Extract(context.Background(), propagation.MapCarrier{traceparent: value})

	return trace.SpanContextFromContext(ctx)
}

// ContextWithAnnotation returns ctx with the span context of the annotation of obj as the remote parent, if valid.
func ContextWithAnnotation(ctx context.Context, obj metav1.Object) context.Context {
	if spanContext := SpanContextOf(obj); spanContext.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, spanContext)
	}

	return ctx
}

// OnlyAnnotation returns the annotations with only the annotation of the trace context, or nil when it is absent.
func OnlyAnnotation(annotations map[string]string) map[string]string {
	value, found := annotations[Annotation]
	if !found {
		return nil
	}

	return map[string]string{Annotation: value}
}

// SetAnnotation puts the span context of ctx into the annotation of obj, or removes the annotation with no span.
func SetAnnotation(ctx context.Context, obj metav1.Object) {
	carrier := propagation.MapCarrier{}
	traceContext.Inject(ctx, carrier)

	annotations := obj.GetAnnotations()

	if value := carrier.Get(traceparent); value != "" {
		if annotations == nil {
			annotations = map[string]string{}
		}

		annotations[Annotation] = value
		obj.SetAnnotations(annotations)

		return
	}

	if _, found := annotations[Annotation]; found {
		delete(annotations, Annotation)
		obj.SetAnnotations(annotations)
	}
}

// WithSpan returns ctx with the trace ID and the span ID of its sampled span in its klog logger, or ctx as it is.
// NVSentinel: commons/pkg/logger/trace_handler.go: TraceContextHandler.Handle
func WithSpan(ctx context.Context) context.Context {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsSampled() {
		return ctx
	}

	logger := klog.FromContext(ctx).WithValues("trace_id", spanContext.TraceID().String(),
		"span_id", spanContext.SpanID().String())

	return klog.NewContext(ctx, logger)
}
