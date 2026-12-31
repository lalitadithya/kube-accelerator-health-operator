package tracing

import (
	"go.opentelemetry.io/otel/attribute"
)

// NodeKey is the attribute of the node on each span: the node of the Incident, of the call, or of the reconcile.
const NodeKey = attribute.Key("accelerator_health.node.name")

// tracerName is the name of the tracer of the spans of the steps.
const tracerName = "github.com/lalitadithya/kube-accelerator-health-operator/pkg/tracing"

// The steps of a reconcile, in the names of their spans after the name of the controller.
const (
	// StepPreconditions is the step that checks whether the reconcile can start.
	StepPreconditions = "preconditions"
	// StepDecide is the step that decides, or plans, the work of the reconcile.
	StepDecide = "decide"
	// StepExecute is the step that applies the decision.
	StepExecute = "execute"
	// StepPersistCondition is the step that writes the condition.
	StepPersistCondition = "persist_condition"
)

// stepsKey is the key of the steps of a reconcile in a context.
type stepsKey struct{}

// traceparent is the key of the W3C trace context in a carrier.
const traceparent = "traceparent"
