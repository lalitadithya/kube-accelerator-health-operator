package tracing

import (
	"fmt"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// linkSampler samples a root with a link, the reconcile of a resync, as its first link, and the other roots with roots.
type linkSampler struct {
	// roots samples the roots with no link.
	roots sdktrace.Sampler
}

// ShouldSample implements sdktrace.Sampler.
func (s linkSampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if len(parameters.Links) == 0 {
		return s.roots.ShouldSample(parameters)
	}

	if parameters.Links[0].SpanContext.IsSampled() {
		return sdktrace.AlwaysSample().ShouldSample(parameters)
	}

	return sdktrace.NeverSample().ShouldSample(parameters)
}

// Description implements sdktrace.Sampler.
func (s linkSampler) Description() string {
	return fmt.Sprintf("ReconcileSampler{link,%s}", s.roots.Description())
}
