// Package tracing makes the tracer providers of the processes, and carries the trace context on the API objects.
//
// A trace follows one change of an Incident: the report, each pass that acts on that version, and the objects of the
// passes. A batch of new nodes starts a trace at its end. The context crosses each boundary in the W3C format, with no
// baggage from the untrusted gRPC callers: in the annotation Annotation, which the remediation plugins read as
// traceparent, and in the headers of the calls. A write with no span removes the annotation.
//
// A resync pass starts its own trace with a link to the change: its object did not change since the last pass, and
// its stage, if any, ended at the generation. PassSampler samples such a root only when the change is sampled.
//
// Step starts each step of a pass as a child span, which the error of the step marks. NodeKey names the node of a span.
//
// With no TracingConfiguration, a process records no span. The spans of the API calls and of the MongoDB commands
// record only under a sampled parent. A pass with no trace context starts a trace at the configured rate.
package tracing
