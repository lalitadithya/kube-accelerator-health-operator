// Package tracing makes the tracer providers of the apiserver and of the controller-manager, and carries the trace
// context on the API objects.
//
// A trace follows one change of an Incident: from the report that changed it, through each pass that acts on that
// version, to the objects that the passes create. The context crosses each boundary in the W3C format: as the
// annotation Annotation on an object, and as headers on the HTTP and gRPC calls. The propagator carries no baggage,
// because the callers of the gRPC API are not trusted.
//
// The annotation is the contract with the remediation plugins: an OpenTelemetry SDK reads it as the value of a
// traceparent header. A write with no span removes the annotation, so an object never keeps the context of an earlier
// change.
//
// A process reads a TracingConfiguration, as the kube-apiserver does, and exports its spans with OTLP over gRPC. With
// no configuration, a process records no span and writes no annotation. The spans of the API calls and of the MongoDB
// commands record only under a sampled parent, so a watch or a poll records nothing. The log lines of a sampled span
// have its trace ID and span ID.
package tracing
