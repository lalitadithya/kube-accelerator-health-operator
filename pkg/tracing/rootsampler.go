package tracing

import (
	"fmt"

	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"k8s.io/apimachinery/pkg/util/sets"
)

// rootSampler samples the root spans with the names of always, and the other root spans at the rate.
type rootSampler struct {
	// rate samples the root spans with the other names.
	rate sdktrace.Sampler
	// always holds the names of the root spans that the sampler always samples.
	always sets.Set[string]
}

// ShouldSample implements sdktrace.Sampler.
func (s rootSampler) ShouldSample(parameters sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if s.always.Has(parameters.Name) {
		return sdktrace.AlwaysSample().ShouldSample(parameters)
	}

	return s.rate.ShouldSample(parameters)
}

// Description implements sdktrace.Sampler.
func (s rootSampler) Description() string {
	return fmt.Sprintf("RootSampler{always=%v,rate=%s}", sets.List(s.always), s.rate.Description())
}
