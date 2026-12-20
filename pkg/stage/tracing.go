package stage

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
	// name is the name of the controller, which starts the name of each span.
	name string
	// reader reads the object of a pass, such as the cache of the manager.
	reader client.Reader
	// reconciler runs the passes in the spans.
	reconciler reconcile.Reconciler
}

// Traced returns r with a span named <name>.reconcile for each pass of an object with a sampled trace annotation.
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
