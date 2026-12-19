package stage

// This file is the span of each pass of a controller. The pass continues the trace of the annotation of its object:
// the trace of the last change of an Incident, or of the pass that created a request (see package tracing).

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// tracerName is the name of the tracer of the passes.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"

// traced is a reconciler whose passes continue the trace of their object.
type traced[T any, PT interface {
	*T
	client.Object
}] struct {
	name       string
	reader     client.Reader
	reconciler reconcile.Reconciler
}

// Traced returns r with a span for each pass, named <name>.reconcile. The pass reads its object from reader, the
// cache of the manager, as Reconcile does first. When the object has the annotation of a sampled trace, the span is a
// child of that context, also for a pass that writes nothing. With no annotation, or with no tracing, the pass has no
// span.
//
// The span has the name and the generation of the object and the reconcile ID. It records the error and the requeue
// of the pass. The logger of the pass gets the trace ID and the span ID. The tracer is the global tracer provider: the
// controller-manager sets it at the start. Each SetupWithManager wraps its reconciler with Traced.
func Traced[T any, PT interface {
	*T
	client.Object
}](name string, reader client.Reader, r reconcile.Reconciler) reconcile.Reconciler {
	return &traced[T, PT]{name: name, reader: reader, reconciler: r}
}

// Reconcile runs a pass of the reconciler in its span.
func (t *traced[T, PT]) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	obj := PT(new(T))
	if err := t.reader.Get(ctx, req.NamespacedName, obj); err != nil {
		return t.reconciler.Reconcile(ctx, req)
	}

	ctx = tracing.ContextWithAnnotation(ctx, obj)
	if !trace.SpanContextFromContext(ctx).IsSampled() {
		return t.reconciler.Reconcile(ctx, req)
	}

	ctx, span := otel.Tracer(tracerName).Start(ctx, t.name+".reconcile", trace.WithAttributes(
		attribute.String("k8s.object.name", obj.GetName()),
		attribute.Int64("k8s.object.generation", obj.GetGeneration()),
		attribute.String("reconcile.id", string(controller.ReconcileIDFromContext(ctx)))))
	defer span.End()

	result, err := t.reconciler.Reconcile(tracing.WithSpan(ctx), req)
	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}

	if result.RequeueAfter > 0 {
		span.SetAttributes(attribute.String("reconcile.requeue_after", result.RequeueAfter.Round(time.Millisecond).
			String()))
	}

	return result, err
}
