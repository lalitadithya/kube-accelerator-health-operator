// Package tracingtest is a collector of spans for the specs: an OTLP gRPC server in the process of the specs, which
// keeps the spans that the processes under test export to it. A process sends its spans to it through the file of
// --tracing-config-file, as it sends them to a real collector.
package tracingtest

import (
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"sync"

	collectortrace "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	tracev1 "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/grpc"
)

// ScheduleDelay is the value of OTEL_BSP_SCHEDULE_DELAY for the processes of the specs, in milliseconds: a process
// exports its spans soon after they end.
const ScheduleDelay = "50"

// Span is a span that the collector received.
type Span struct {
	// Service is the service.name of the process of the span.
	Service string
	Name    string
	// TraceID, SpanID and ParentSpanID are hexadecimal. ParentSpanID is empty for a root span.
	TraceID, SpanID, ParentSpanID string
	// Attributes holds each attribute of the span as a string.
	Attributes map[string]string
	// Links holds the span contexts of the links of the span, as TraceID/SpanID.
	Links []string
	// Events holds the names of the events of the span.
	Events []string
	// Error tells whether the status of the span is an error.
	Error bool
}

// Collector is an OTLP gRPC server that keeps the spans that it receives.
type Collector struct {
	collectortrace.UnimplementedTraceServiceServer

	server   *grpc.Server
	listener net.Listener

	mu    sync.Mutex
	spans []Span
}

// Start starts a collector on a free port of the loopback address.
func Start(ctx context.Context) (*Collector, error) {
	var listenConfig net.ListenConfig

	listener, err := listenConfig.Listen(ctx, "tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}

	c := &Collector{server: grpc.NewServer(), listener: listener}
	collectortrace.RegisterTraceServiceServer(c.server, c)

	go func() { _ = c.server.Serve(listener) }()

	return c, nil
}

// Stop stops the collector.
func (c *Collector) Stop() {
	c.server.Stop()
}

// Endpoint is the address of the collector.
func (c *Collector) Endpoint() string {
	return c.listener.Addr().String()
}

// WriteConfig writes a TracingConfiguration to a file in dir, and returns the path of the file. The configuration has
// the endpoint of the collector and the rate per million.
func (c *Collector) WriteConfig(dir string, samplingRatePerMillion int32) (string, error) {
	path := filepath.Join(dir, "tracing.yaml")
	content := fmt.Sprintf("apiVersion: apiserver.config.k8s.io/v1\nkind: TracingConfiguration\n"+
		"endpoint: %s\nsamplingRatePerMillion: %d\n", c.Endpoint(), samplingRatePerMillion)

	return path, os.WriteFile(path, []byte(content), 0o600)
}

// Export keeps the spans of a request.
func (c *Collector) Export(_ context.Context, request *collectortrace.ExportTraceServiceRequest) (
	*collectortrace.ExportTraceServiceResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for _, resourceSpans := range request.GetResourceSpans() {
		service := attributes(resourceSpans.GetResource().GetAttributes())["service.name"]

		for _, scopeSpans := range resourceSpans.GetScopeSpans() {
			for _, span := range scopeSpans.GetSpans() {
				c.spans = append(c.spans, spanOf(service, span))
			}
		}
	}

	return &collectortrace.ExportTraceServiceResponse{}, nil
}

// Spans returns a copy of the spans that the collector received.
func (c *Collector) Spans() []Span {
	c.mu.Lock()
	defer c.mu.Unlock()

	return slices.Clone(c.spans)
}

// Trace returns the spans of the trace with the ID traceID.
func (c *Collector) Trace(traceID string) []Span {
	var spans []Span

	for _, span := range c.Spans() {
		if span.TraceID == traceID {
			spans = append(spans, span)
		}
	}

	return spans
}

// spanOf returns the Span of an OTLP span of the process service.
func spanOf(service string, span *tracev1.Span) Span {
	s := Span{
		Service:      service,
		Name:         span.GetName(),
		TraceID:      hex.EncodeToString(span.GetTraceId()),
		SpanID:       hex.EncodeToString(span.GetSpanId()),
		ParentSpanID: hex.EncodeToString(span.GetParentSpanId()),
		Attributes:   attributes(span.GetAttributes()),
		Error:        span.GetStatus().GetCode() == tracev1.Status_STATUS_CODE_ERROR,
	}

	for _, link := range span.GetLinks() {
		s.Links = append(s.Links, hex.EncodeToString(link.GetTraceId())+"/"+hex.EncodeToString(link.GetSpanId()))
	}

	for _, event := range span.GetEvents() {
		s.Events = append(s.Events, event.GetName())
	}

	return s
}

// attributes returns the values of the attributes as strings.
func attributes(list []*commonv1.KeyValue) map[string]string {
	values := make(map[string]string, len(list))

	for _, attribute := range list {
		value := attribute.GetValue()

		switch value.GetValue().(type) {
		case *commonv1.AnyValue_StringValue:
			values[attribute.GetKey()] = value.GetStringValue()
		case *commonv1.AnyValue_IntValue:
			values[attribute.GetKey()] = fmt.Sprint(value.GetIntValue())
		case *commonv1.AnyValue_BoolValue:
			values[attribute.GetKey()] = fmt.Sprint(value.GetBoolValue())
		default:
			values[attribute.GetKey()] = value.String()
		}
	}

	return values
}
