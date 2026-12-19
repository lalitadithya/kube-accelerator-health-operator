package tracing

import (
	"context"
	"os"
	"path/filepath"
	"strings"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	tracingapi "k8s.io/component-base/tracing/api/v1"
	"k8s.io/klog/v2"
	"k8s.io/utils/ptr"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing/tracingtest"
)

// writeConfig writes content to a file of a new folder, and returns the path of the file.
func writeConfig(content string) string {
	GinkgoHelper()

	path := filepath.Join(GinkgoT().TempDir(), "tracing.yaml")
	Expect(os.WriteFile(path, []byte(content), 0o600)).To(Succeed())

	return path
}

// newProvider returns a provider with the sampler that keeps its spans in memory.
func newProvider(sampler sdktrace.Sampler) (*sdktrace.TracerProvider, *tracetest.InMemoryExporter) {
	exporter := tracetest.NewInMemoryExporter()

	return sdktrace.NewTracerProvider(sdktrace.WithSampler(sampler), sdktrace.WithSyncer(exporter)), exporter
}

// remoteParent returns ctx with a remote parent span context, sampled or not.
func remoteParent(sampled bool) context.Context {
	GinkgoHelper()

	traceID, err := trace.TraceIDFromHex("0123456789abcdef0123456789abcdef")
	Expect(err).NotTo(HaveOccurred())

	spanID, err := trace.SpanIDFromHex("0123456789abcdef")
	Expect(err).NotTo(HaveOccurred())

	config := trace.SpanContextConfig{TraceID: traceID, SpanID: spanID, Remote: true}
	if sampled {
		config.TraceFlags = trace.FlagsSampled
	}

	return trace.ContextWithRemoteSpanContext(context.Background(), trace.NewSpanContext(config))
}

var _ = Describe("The tracing configuration", func() {
	It("is nil with no file", func() {
		Expect(ReadConfiguration("")).To(BeNil())
	})

	It("reads the endpoint and the sampling rate of a TracingConfiguration of the kube-apiserver", func() {
		config, err := ReadConfiguration(writeConfig("apiVersion: apiserver.config.k8s.io/v1\n" +
			"kind: TracingConfiguration\nendpoint: collector:4317\nsamplingRatePerMillion: 1000\n"))

		Expect(err).NotTo(HaveOccurred())
		Expect(config.Endpoint).To(HaveValue(Equal("collector:4317")))
		Expect(config.SamplingRatePerMillion).To(HaveValue(BeEquivalentTo(1000)))
	})

	It("refuses a rate above one million, an unknown field and a file that does not exist", func() {
		_, err := ReadConfiguration(writeConfig("apiVersion: apiserver.config.k8s.io/v1\n" +
			"kind: TracingConfiguration\nsamplingRatePerMillion: 2000000\n"))
		Expect(err).To(MatchError(ContainSubstring("is not valid")))

		_, err = ReadConfiguration(writeConfig("apiVersion: apiserver.config.k8s.io/v1\n" +
			"kind: TracingConfiguration\nrate: 1\n"))
		Expect(err).To(MatchError(ContainSubstring("failed to decode")))

		_, err = ReadConfiguration(filepath.Join(GinkgoT().TempDir(), "missing.yaml"))
		Expect(err).To(MatchError(ContainSubstring("failed to read")))
	})
})

var _ = Describe("The samplers", func() {
	It("of the roots sample each root with an always name, and the other roots at the rate", func() {
		provider, _ := newProvider(RootSampler(nil, "write"))
		tracer := provider.Tracer("spec")

		_, write := tracer.Start(context.Background(), "write")
		_, report := tracer.Start(context.Background(), "report")
		Expect([]bool{write.SpanContext().IsSampled(), report.SpanContext().IsSampled()}).To(Equal([]bool{
			true, false}))

		provider, _ = newProvider(RootSampler(&tracingapi.TracingConfiguration{
			SamplingRatePerMillion: ptr.To[int32](1000000)}, "write"))
		_, report = provider.Tracer("spec").Start(context.Background(), "report")
		Expect(report.SpanContext().IsSampled()).To(BeTrue())
	})

	It("of the roots follow a parent, also for an always name", func() {
		provider, _ := newProvider(RootSampler(nil, "write"))
		tracer := provider.Tracer("spec")

		_, sampled := tracer.Start(remoteParent(true), "report")
		_, unsampled := tracer.Start(remoteParent(false), "write")
		Expect([]bool{sampled.SpanContext().IsSampled(), unsampled.SpanContext().IsSampled()}).To(Equal([]bool{
			true, false}))
	})

	It("of the children record a span only under a sampled parent", func() {
		provider, exporter := newProvider(ChildSampler())
		tracer := provider.Tracer("spec")

		for _, ctx := range []context.Context{context.Background(), remoteParent(false), remoteParent(true)} {
			_, span := tracer.Start(ctx, "child")
			span.End()
		}

		Expect(exporter.GetSpans()).To(HaveLen(1))
		Expect(exporter.GetSpans()[0].Parent.SpanID().String()).To(Equal("0123456789abcdef"))
	})
})

var _ = Describe("The annotation of the trace context", func() {
	It("holds the W3C context of a span, which a pass continues as the parent of its span", func() {
		provider, exporter := newProvider(ChildSampler())
		ctx, span := provider.Tracer("spec").Start(remoteParent(true), "write")

		incident := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"a": "b"}}}
		SetAnnotation(ctx, incident)

		written := span.SpanContext()
		Expect(incident.Annotations).To(HaveKeyWithValue(Annotation,
			"00-"+written.TraceID().String()+"-"+written.SpanID().String()+"-01"))
		Expect(SpanContextOf(incident).TraceID()).To(Equal(written.TraceID()))
		Expect(SpanContextOf(incident).SpanID()).To(Equal(written.SpanID()))

		_, pass := provider.Tracer("spec").Start(ContextWithAnnotation(context.Background(), incident), "pass")
		pass.End()

		spans := exporter.GetSpans()
		Expect(spans).To(HaveLen(1))
		Expect(spans[0].Parent.SpanID()).To(Equal(written.SpanID()))
		Expect(spans[0].SpanContext.TraceID()).To(Equal(written.TraceID()))
	})

	It("is not valid when it is missing or malformed, and a span then starts no trace of it", func() {
		for _, annotations := range []map[string]string{nil, {Annotation: "not-a-trace-context"},
			{Annotation: "00-00000000000000000000000000000000-0000000000000000-01"}} {
			obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Annotations: annotations}}

			Expect(SpanContextOf(obj).IsValid()).To(BeFalse(), "%v", annotations)
			Expect(trace.SpanContextFromContext(ContextWithAnnotation(context.Background(), obj)).IsValid()).
				To(BeFalse())
		}
	})

	It("goes away when the context has no span, and the other annotations stay", func() {
		obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{"a": "b",
			Annotation: "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"}}}

		SetAnnotation(context.Background(), obj)

		Expect(obj.Annotations).To(Equal(map[string]string{"a": "b"}))
	})

	It("is the only annotation that a cache keeps", func() {
		Expect(OnlyAnnotation(map[string]string{"a": "b", Annotation: "value"})).To(Equal(map[string]string{
			Annotation: "value"}))
		Expect(OnlyAnnotation(map[string]string{"a": "b"})).To(BeNil())
	})
})

var _ = Describe("The logger of a span", func() {
	// logged returns the line that the logger of ctx writes.
	logged := func(ctx context.Context) string {
		var line string

		logger := funcr.New(func(_, args string) { line = args }, funcr.Options{})
		klog.FromContext(WithSpan(klog.NewContext(ctx, logger))).Info("pass")

		return line
	}

	It("has the trace ID and the span ID of a sampled span", func() {
		provider, _ := newProvider(ChildSampler())
		ctx, span := provider.Tracer("spec").Start(remoteParent(true), "pass")

		line := logged(ctx)
		Expect(line).To(ContainSubstring(`"trace_id"="` + span.SpanContext().TraceID().String() + `"`))
		Expect(line).To(ContainSubstring(`"span_id"="` + span.SpanContext().SpanID().String() + `"`))
	})

	It("has no IDs with no span, or with a span that is not sampled", func() {
		provider, _ := newProvider(ChildSampler())
		ctx, _ := provider.Tracer("spec").Start(context.Background(), "pass")

		Expect(logged(context.Background())).NotTo(ContainSubstring("trace_id"))
		Expect(logged(ctx)).NotTo(ContainSubstring("trace_id"))
	})
})

var _ = Describe("The tracer provider of a process", func() {
	It("records nothing with no configuration", func() {
		provider, err := NewProvider(context.Background(), nil, "spec", RootSampler(nil, "write"))
		Expect(err).NotTo(HaveOccurred())

		_, span := provider.Tracer("spec").Start(context.Background(), "write")
		Expect(span.IsRecording()).To(BeFalse())
	})

	It("exports the spans to the collector of the configuration, with the name and the version of the process",
		func(ctx SpecContext) {
			collector, err := tracingtest.Start(ctx)
			Expect(err).NotTo(HaveOccurred())
			DeferCleanup(collector.Stop)

			path, err := collector.WriteConfig(GinkgoT().TempDir(), 1000000)
			Expect(err).NotTo(HaveOccurred())

			config, err := ReadConfiguration(path)
			Expect(err).NotTo(HaveOccurred())

			provider, err := NewProvider(ctx, config, "accelerator-health-spec", RootSampler(config))
			Expect(err).NotTo(HaveOccurred())

			_, span := provider.Tracer("spec").Start(ctx, "report")
			span.End()

			// The shutdown exports the spans of the batch.
			Expect(provider.Shutdown(ctx)).To(Succeed())

			spans := collector.Spans()
			Expect(spans).To(HaveLen(1))
			Expect(spans[0].Name).To(Equal("report"))
			Expect(spans[0].Service).To(Equal("accelerator-health-spec"))
			Expect(strings.ToLower(spans[0].TraceID)).To(Equal(span.SpanContext().TraceID().String()))
		})
})
