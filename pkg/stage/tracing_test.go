package stage

import (
	"context"
	"errors"
	"time"

	"github.com/go-logr/logr/funcr"
	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
	utilrand "k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// reconcilerFunc is a reconcile.Reconciler of a function.
type reconcilerFunc func(context.Context, reconcile.Request) (reconcile.Result, error)

func (f reconcilerFunc) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	return f(ctx, req)
}

// The specs set the global tracer provider of the process, as the controller-manager does, to a provider that keeps
// the spans in memory. The writes of the incident service start the traces, so a second provider samples them always.
var _ = Describe("The span of a pass", func() {
	var (
		exporter *tracetest.InMemoryExporter
		provider *sdktrace.TracerProvider
		writes   = sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample())).Tracer("spec")
	)

	BeforeEach(func() {
		exporter = tracetest.NewInMemoryExporter()
		provider = sdktrace.NewTracerProvider(sdktrace.WithSampler(tracing.ChildSampler()),
			sdktrace.WithSyncer(exporter))

		previous := otel.GetTracerProvider()
		otel.SetTracerProvider(provider)
		DeferCleanup(otel.SetTracerProvider, previous)
	})

	It("continues the trace of the annotation of its object, with the error of the pass and the IDs in its logs",
		func(ctx SpecContext) {
			name := "traced-" + utilrand.String(6)
			incident := createIncident(ctx, name)

			writeCtx, write := writes.Start(ctx, "incidentservice.write")
			tracing.SetAnnotation(writeCtx, incident)
			Expect(env.Client.Update(ctx, incident)).To(Succeed())

			var logged string

			logger := funcr.New(func(_, args string) { logged = args }, funcr.Options{})
			failure := errors.New("failure")
			r := Traced[v1alpha1.Incident]("spec", env.Client, reconcilerFunc(func(ctx context.Context,
				_ reconcile.Request) (reconcile.Result, error) {
				klog.FromContext(ctx).Info("pass")

				return reconcile.Result{RequeueAfter: time.Minute}, failure
			}))

			_, err := r.Reconcile(klog.NewContext(ctx, logger), reconcile.Request{
				NamespacedName: client.ObjectKey{Name: name}})
			Expect(err).To(MatchError(failure))

			spans := exporter.GetSpans()
			Expect(spans).To(HaveLen(1))
			Expect(spans[0].Name).To(Equal("spec.reconcile"))
			Expect(spans[0].Parent.SpanID()).To(Equal(write.SpanContext().SpanID()))
			Expect(spans[0].SpanContext.TraceID()).To(Equal(write.SpanContext().TraceID()))
			Expect(spans[0].Status.Code).To(Equal(codes.Error))
			Expect(spans[0].Attributes).To(ContainElements(attribute.String("k8s.object.name", name),
				attribute.String("reconcile.requeue_after", "1m0s")))
			Expect(logged).To(ContainSubstring(`"trace_id"="` + write.SpanContext().TraceID().String() + `"`))
		})

	It("is not there for an object with no annotation, or with no object", func(ctx SpecContext) {
		name := "untraced-" + utilrand.String(6)
		createIncident(ctx, name)

		passes := 0
		r := Traced[v1alpha1.Incident]("spec", env.Client, reconcilerFunc(func(context.Context,
			reconcile.Request) (reconcile.Result, error) {
			passes++

			return reconcile.Result{}, nil
		}))

		for _, key := range []string{name, "missing-" + utilrand.String(6)} {
			_, err := r.Reconcile(ctx, reconcile.Request{NamespacedName: client.ObjectKey{Name: key}})
			Expect(err).NotTo(HaveOccurred())
		}

		Expect(passes).To(Equal(2))
		Expect(exporter.GetSpans()).To(BeEmpty())
	})

	It("gets an event for each record of a stage", func(ctx SpecContext) {
		incident := createIncident(ctx, "recorded-"+utilrand.String(6))

		writeCtx, _ := writes.Start(ctx, "incidentservice.write")
		passCtx, pass := otel.Tracer("spec").Start(writeCtx, "quarantine.reconcile")

		_, err := Record(passCtx, env.Client, incident, quarantineStage, &v1alpha1.IncidentStatus{
			Quarantine: &v1alpha1.QuarantineStatus{Cordoned: true}}, quarantined(incident))
		Expect(err).NotTo(HaveOccurred())
		pass.End()

		spans := exporter.GetSpans()
		Expect(spans).To(HaveLen(1))
		Expect(spans[0].Events).To(ConsistOf(And(HaveField("Name", "stage.recorded"),
			HaveField("Attributes", ContainElements(attribute.String(labelStage, quarantineStage),
				attribute.String("condition.type", v1alpha1.ConditionQuarantined),
				attribute.String("condition.status", "True"),
				attribute.String("condition.reason", v1alpha1.ReasonSucceeded))))))
		Expect(trace.SpanContextFromContext(passCtx).IsSampled()).To(BeTrue())
	})
})
