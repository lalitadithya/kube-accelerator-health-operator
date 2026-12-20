// Package tracingtest is a collector of spans for the specs: an OTLP gRPC server in the process of the specs.
//
// The collector keeps the spans that the processes under test export to it. A process sends its spans to it through
// the file of --tracing-config-file, as it sends them to a real collector. ScheduleDelay makes a process export a span
// soon after its end.
package tracingtest
