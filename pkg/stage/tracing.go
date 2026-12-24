package stage

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	incidentv1alpha1 "github.com/lalitadithya/kube-accelerator-health-operator/api/v1alpha1"
	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"
)

// tracerName is the name of the tracer of the passes.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/stage"

// ParentFunc returns the object of the pass of req, and the object whose annotation holds its trace context; or nils.
type ParentFunc func(ctx context.Context, req reconcile.Request) (obj, carrier client.Object)

// traced is a reconciler whose passes have a span, with a child span for each step.
type traced struct {
	// name is the name of the controller, which starts the name of each span.
	name string
	// parentOf finds the object and the trace context of a pass, or is nil for a pass with neither.
	parentOf ParentFunc
	// ended reports whether the stage ended its work at the generation of the object, or is nil with no stage.
	ended func(client.Object) bool
	// versions holds the resourceVersion of the object with the trace context at the last pass of each request.
	versions sync.Map
	// reconciler runs the passes in the spans.
	reconciler reconcile.Reconciler
}

// Traced returns reconciler with a span <name>.reconcile for each pass, a child of the annotation of its object.
func Traced[T any, PT interface {
	*T
	client.Object
}](name string, reader client.Reader, reconciler reconcile.Reconciler) reconcile.Reconciler {
	return &traced{
		name:       name,
		parentOf:   readObject[T, PT](reader),
		reconciler: reconciler,
	}
}

// TracedStage returns reconciler as Traced, where a resync pass also needs the end of the stage conditionType.
func TracedStage(
	name string,
	conditionType string,
	reader client.Reader,
	reconciler reconcile.Reconciler,
) reconcile.Reconciler {
	return &traced{
		name:     name,
		parentOf: readObject[incidentv1alpha1.Incident](reader),
		ended: func(obj client.Object) bool {
			incident, ok := obj.(*incidentv1alpha1.Incident)
			if !ok {
				return false
			}

			condition := meta.FindStatusCondition(incident.Status.Conditions, conditionType)

			return condition != nil && condition.ObservedGeneration == incident.Generation &&
				condition.Reason != incidentv1alpha1.ReasonInProgress
		},
		reconciler: reconciler,
	}
}

// TracedBy returns reconciler with a span <name>.reconcile for each pass, a child of parentOf or a new trace.
func TracedBy(name string, parentOf ParentFunc, reconciler reconcile.Reconciler) reconcile.Reconciler {
	return &traced{
		name:       name,
		parentOf:   parentOf,
		reconciler: reconciler,
	}
}

// readObject returns the ParentFunc that reads the object of a pass with reader: the object holds its trace context.
func readObject[T any, PT interface {
	*T
	client.Object
}](reader client.Reader) ParentFunc {
	return func(ctx context.Context, req reconcile.Request) (client.Object, client.Object) {
		obj := PT(new(T))
		if err := reader.Get(ctx, req.NamespacedName, obj); err != nil {
			return nil, nil
		}

		return obj, obj
	}
}

// Reconcile runs a pass of the reconciler in its span, and ends the span of its last step with the error of the pass.
func (t *traced) Reconcile(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
	var obj, carrier client.Object
	if t.parentOf != nil {
		obj, carrier = t.parentOf(ctx, req)
	}

	options := []trace.SpanStartOption{
		trace.WithAttributes(
			attribute.String("k8s.object.name", req.Name),
			attribute.String("reconcile.id", string(controller.ReconcileIDFromContext(ctx))),
		),
	}

	if carrier == nil {
		t.versions.Delete(req.NamespacedName)
	} else {
		ctx = tracing.ContextWithAnnotation(ctx, carrier)

		if change := trace.SpanContextFromContext(ctx); t.resync(req, carrier) && change.IsValid() {
			options = append(options, trace.WithNewRoot(), trace.WithLinks(trace.Link{SpanContext: change}))
		}
	}

	nodeName := nodeOf(obj)

	ctx, span := otel.Tracer(tracerName).Start(ctx, t.name+".reconcile", options...)
	defer span.End()

	if obj != nil {
		span.SetAttributes(attribute.Int64("k8s.object.generation", obj.GetGeneration()))
	}

	if nodeName != "" {
		span.SetAttributes(tracing.NodeKey.String(nodeName))
	}

	ctx = tracing.WithSteps(tracing.WithSpan(ctx), t.name, nodeName)

	result, err := t.reconciler.Reconcile(ctx, req)
	tracing.EndSteps(ctx, err)

	if err != nil {
		span.SetStatus(codes.Error, err.Error())
	}

	if result.RequeueAfter > 0 {
		requeueAfter := result.RequeueAfter.Round(time.Millisecond)
		span.SetAttributes(attribute.String("reconcile.requeue_after", requeueAfter.String()))
	}

	return result, err
}

// resync records the version of carrier, and reports whether the last pass of req saw it, after the end of the stage.
func (t *traced) resync(req reconcile.Request, carrier client.Object) bool {
	last, found := t.versions.Swap(req.NamespacedName, carrier.GetResourceVersion())

	return found && last == carrier.GetResourceVersion() && (t.ended == nil || t.ended(carrier))
}

// nodeOf returns the node of obj: of an Incident, of a Node, or of a ValidationRequest with one target, else "".
func nodeOf(obj client.Object) string {
	switch typed := obj.(type) {
	case *incidentv1alpha1.Incident:
		return incidentv1alpha1.NodeName(&typed.Spec)
	case *corev1.Node:
		return typed.Name
	case *incidentv1alpha1.ValidationRequest:
		if len(typed.Spec.Targets) == 1 {
			return typed.Spec.Targets[0].Name
		}
	}

	return ""
}
