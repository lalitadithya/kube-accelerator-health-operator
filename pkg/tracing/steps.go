package tracing

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// steps are the spans of the steps of one reconcile: each step is a child of the span of the reconcile.
type steps struct {
	// reconcile is the context of the span of the reconcile.
	reconcile context.Context
	// controller starts the name of the span of each step.
	controller string
	// node holds the attribute of the node of the reconcile, or nothing.
	node []attribute.KeyValue
	// current is the span of the step that runs, or nil.
	current trace.Span
	// ended is the error with which EndStep ended a step, or nil.
	ended error
}

// WithSteps returns ctx, the context of the span of a reconcile of controller, with its steps and its node.
func WithSteps(ctx context.Context, controller, nodeName string) context.Context {
	reconcileSteps := &steps{reconcile: ctx, controller: controller}
	if nodeName != "" {
		reconcileSteps.node = []attribute.KeyValue{NodeKey.String(nodeName)}
	}

	return context.WithValue(ctx, stepsKey{}, reconcileSteps)
}

// Step ends the step that runs in the reconcile of ctx, and starts the step name as a child span of the reconcile.
func Step(ctx context.Context, name string) context.Context {
	reconcileSteps, found := ctx.Value(stepsKey{}).(*steps)
	if !found {
		return ctx
	}

	reconcileSteps.end(nil)

	_, reconcileSteps.current = trace.SpanFromContext(reconcileSteps.reconcile).
		TracerProvider().
		Tracer(tracerName).
		Start(reconcileSteps.reconcile, reconcileSteps.controller+"."+name, trace.WithAttributes(reconcileSteps.node...))

	return trace.ContextWithSpan(ctx, reconcileSteps.current)
}

// EndStep ends the step that runs in the reconcile of ctx with err, for a reconcile that goes on after a failed step.
func EndStep(ctx context.Context, err error) {
	if reconcileSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		reconcileSteps.ended = err
		reconcileSteps.end(err)
	}
}

// EndSteps ends the step that runs with err, the error of the reconcile, without the error of EndStep that err holds.
func EndSteps(ctx context.Context, err error) {
	if reconcileSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		if err != nil {
			err = withoutError(err, reconcileSteps.ended)
		}

		reconcileSteps.end(err)
	}
}

// withoutError returns err without ended: nil for an err that holds only ended, or the other errors of a join.
func withoutError(err, ended error) error {
	if ended == nil || !errors.Is(err, ended) {
		return err
	}

	var joined interface{ Unwrap() []error }
	if !errors.As(err, &joined) {
		return nil
	}

	var others []error

	for _, part := range joined.Unwrap() {
		if !errors.Is(part, ended) {
			others = append(others, part)
		}
	}

	return errors.Join(others...)
}

// end ends the span of the step that runs, with the error status of err when it is not nil.
func (s *steps) end(err error) {
	if s.current == nil {
		return
	}

	if err != nil {
		s.current.SetStatus(codes.Error, err.Error())
	}

	s.current.End()
	s.current = nil
}

// Start starts the span name as a child of the span of ctx, with the node of the reconcile of ctx and the attributes.
func Start(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	options := []trace.SpanStartOption{trace.WithAttributes(attributes...)}
	if reconcileSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		options = []trace.SpanStartOption{trace.WithAttributes(reconcileSteps.node...), options[0]}
	}

	return trace.SpanFromContext(ctx).
		TracerProvider().
		Tracer(tracerName).
		Start(ctx, name, options...)
}

// End ends span, with the error status of the error at err when it is not nil.
func End(span trace.Span, err *error) {
	if *err != nil {
		span.SetStatus(codes.Error, (*err).Error())
	}

	span.End()
}
