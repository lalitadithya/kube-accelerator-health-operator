package tracing

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// NodeKey is the attribute of the node on each span: the node of the Incident, of the call, or of the pass.
const NodeKey = attribute.Key("accelerator_health.node.name")

// tracerName is the name of the tracer of the spans of the steps.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"

// The steps of a pass, in the names of their spans after the name of the controller.
const (
	// StepPreconditions is the step that checks whether the pass can start.
	StepPreconditions = "preconditions"
	// StepDecide is the step that decides, or plans, the work of the pass.
	StepDecide = "decide"
	// StepPersistDecision is the step that writes a new decision.
	StepPersistDecision = "persist_decision"
	// StepExecute is the step that applies the decision.
	StepExecute = "execute"
	// StepPersistCondition is the step that writes the condition.
	StepPersistCondition = "persist_condition"
)

// stepsKey is the key of the steps of a pass in a context.
type stepsKey struct{}

// steps are the spans of the steps of one pass: each step is a child of the span of the pass.
type steps struct {
	// pass is the context of the span of the pass.
	pass context.Context
	// controller starts the name of the span of each step.
	controller string
	// node holds the attribute of the node of the pass, or nothing.
	node []attribute.KeyValue
	// current is the span of the step that runs, or nil.
	current trace.Span
	// ended is the error with which EndStep ended a step, or nil.
	ended error
}

// WithSteps returns ctx, the context of the span of a pass of controller, with the steps of the pass and its node.
func WithSteps(ctx context.Context, controller, nodeName string) context.Context {
	passSteps := &steps{pass: ctx, controller: controller}
	if nodeName != "" {
		passSteps.node = []attribute.KeyValue{NodeKey.String(nodeName)}
	}

	return context.WithValue(ctx, stepsKey{}, passSteps)
}

// Step ends the step that runs in the pass of ctx, and starts the step name as a child span of the pass.
func Step(ctx context.Context, name string) context.Context {
	passSteps, found := ctx.Value(stepsKey{}).(*steps)
	if !found {
		return ctx
	}

	passSteps.end(nil)

	_, passSteps.current = trace.SpanFromContext(passSteps.pass).
		TracerProvider().
		Tracer(tracerName).
		Start(passSteps.pass, passSteps.controller+"."+name, trace.WithAttributes(passSteps.node...))

	return trace.ContextWithSpan(ctx, passSteps.current)
}

// EndStep ends the step that runs in the pass of ctx with err, for a pass that goes on after a failed step.
func EndStep(ctx context.Context, err error) {
	if passSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		passSteps.ended = err
		passSteps.end(err)
	}
}

// EndSteps ends the step that runs with err, the error of the pass, without the error of EndStep that err holds.
func EndSteps(ctx context.Context, err error) {
	if passSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		passSteps.end(withoutError(err, passSteps.ended))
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

// Start starts the span name as a child of the span of ctx, with the node of the pass of ctx and the attributes.
func Start(ctx context.Context, name string, attributes ...attribute.KeyValue) (context.Context, trace.Span) {
	options := []trace.SpanStartOption{trace.WithAttributes(attributes...)}
	if passSteps, found := ctx.Value(stepsKey{}).(*steps); found {
		options = []trace.SpanStartOption{trace.WithAttributes(passSteps.node...), options[0]}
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
