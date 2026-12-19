// Package tracing makes the tracer providers of the apiserver and of the controller-manager, and carries the trace
// context on the API objects.
//
// A trace follows one change of an Incident: from the Report that changed it, through each pass that acts on that
// version, to the objects that the passes create. The context crosses each boundary as the annotation Annotation in the
// W3C format, and as W3C headers on the HTTP calls. With no configuration, a process has no span and writes no
// annotation.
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

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/version"
)

// Annotation is the annotation of an object that holds a W3C trace context: on an Incident, the context of its last
// change; on an object that a stage creates, the context of the pass that created it. It is the contract with the
// remediation plugins: an OpenTelemetry SDK reads it with the W3C TraceContext propagator, as the value of the
// traceparent header.
const Annotation = v1alpha1.TraceparentAnnotation

// traceparent is the key of the W3C trace context in a carrier.
const traceparent = "traceparent"

// traceContext is the propagator of the annotation and of the headers of the gRPC API: W3C TraceContext only. The
// callers of the gRPC API are not trusted, so their baggage stays out.
var traceContext = propagation.TraceContext{}

// codecs decode the TracingConfiguration of a file, in each version of the group apiserver.config.k8s.io.
var codecs = func() serializer.CodecFactory {
	scheme := runtime.NewScheme()
	install.Install(scheme)

	return serializer.NewCodecFactory(scheme, serializer.EnableStrict)
}()

// ReadConfiguration reads the TracingConfiguration of the file at path, in the format of the kube-apiserver, and
// checks it. An empty path gives nil: no tracing.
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

	if errs := tracingapi.ValidateTracingConfiguration(&config.TracingConfiguration, nil,
		field.NewPath("tracing")); len(errs) > 0 {
		return nil, fmt.Errorf("the tracing configuration %s is not valid: %w", path, errs.ToAggregate())
	}

	return &config.TracingConfiguration, nil
}

// RootSampler returns the sampler of a provider that starts traces. A span with a parent follows the parent. A root
// span with a name of always is always sampled, and each other root span at the rate of config. With no rate, only
// the roots of always are sampled.
func RootSampler(config *tracingapi.TracingConfiguration, always ...string) sdktrace.Sampler {
	rate := sdktrace.NeverSample()
	if config != nil && config.SamplingRatePerMillion != nil && *config.SamplingRatePerMillion > 0 {
		rate = sdktrace.TraceIDRatioBased(float64(*config.SamplingRatePerMillion) / float64(1000000))
	}

	return sdktrace.ParentBased(rootSampler{rate: rate, always: sets.New(always...)})
}

// ChildSampler returns the sampler of a provider that starts no trace: it records a span only when its parent is
// sampled. The server and client spans of the API calls and the MongoDB commands use it. Thus a watch, a list of an
// informer or a poll of a change stream records nothing.
func ChildSampler() sdktrace.Sampler {
	return sdktrace.ParentBased(sdktrace.NeverSample())
}

// rootSampler samples the root spans with the names of always, and the other root spans at the rate.
type rootSampler struct {
	rate   sdktrace.Sampler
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

// NewProvider returns a tracer provider of the process service with sampler. It exports the spans in batches to the
// collector of config, as the Kubernetes components do: OTLP over gRPC, with no TLS. The resource has the name and the
// version of the process, and the attributes of OTEL_RESOURCE_ATTRIBUTES. A nil config gives a provider that records
// nothing.
// Kubernetes: staging/src/k8s.io/component-base/tracing/utils.go: NewProvider
func NewProvider(ctx context.Context, config *tracingapi.TracingConfiguration, service string,
	sampler sdktrace.Sampler) (componenttracing.TracerProvider, error) {
	if config == nil {
		return componenttracing.NewNoopTracerProvider(), nil
	}

	options := []otlptracegrpc.Option{otlptracegrpc.WithInsecure()}
	if config.Endpoint != nil {
		options = append(options, otlptracegrpc.WithEndpoint(*config.Endpoint))
	}

	exporter, err := otlptracegrpc.New(ctx, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create the exporter of the spans: %w", err)
	}

	res, err := resource.New(ctx, resource.WithFromEnv(),
		resource.WithAttributes(semconv.ServiceName(service), semconv.ServiceVersion(version.Get())))
	if err != nil {
		return nil, fmt.Errorf("failed to create the resource of the spans: %w", err)
	}

	return sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler), sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res)), nil
}

// Propagator returns the propagator of the trace context on the HTTP and gRPC calls: W3C TraceContext.
func Propagator() propagation.TextMapPropagator {
	return traceContext
}

// SpanContextOf returns the span context of the annotation of obj. It is not valid when obj has no annotation, or an
// annotation that is not a W3C trace context.
func SpanContextOf(obj metav1.Object) trace.SpanContext {
	value := obj.GetAnnotations()[Annotation]
	if value == "" {
		return trace.SpanContext{}
	}

	ctx := traceContext.Extract(context.Background(), propagation.MapCarrier{traceparent: value})

	return trace.SpanContextFromContext(ctx)
}

// ContextWithAnnotation returns ctx with the span context of the annotation of obj as the remote parent of the next
// span. With no valid annotation, it returns ctx.
func ContextWithAnnotation(ctx context.Context, obj metav1.Object) context.Context {
	if spanContext := SpanContextOf(obj); spanContext.IsValid() {
		return trace.ContextWithRemoteSpanContext(ctx, spanContext)
	}

	return ctx
}

// OnlyAnnotation returns the annotations with only the annotation of the trace context, or nil when annotations do
// not have it. A cache keeps the trace context of an object with it, and drops the other annotations.
func OnlyAnnotation(annotations map[string]string) map[string]string {
	value, found := annotations[Annotation]
	if !found {
		return nil
	}

	return map[string]string{Annotation: value}
}

// SetAnnotation puts the span context of ctx into the annotation of obj. With no valid span context, it removes the
// annotation: an object never keeps the context of an earlier change.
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

// WithSpan returns ctx with the trace ID and the span ID of the sampled span of ctx in its klog logger. The logs of
// NVSentinel have the same IDs. A ctx with no sampled span comes back as is: its IDs lead to no trace.
// NVSentinel: commons/pkg/logger/trace_handler.go: TraceContextHandler.Handle
func WithSpan(ctx context.Context) context.Context {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsSampled() {
		return ctx
	}

	return klog.NewContext(ctx, klog.FromContext(ctx).WithValues("trace_id", spanContext.TraceID().String(),
		"span_id", spanContext.SpanID().String()))
}
