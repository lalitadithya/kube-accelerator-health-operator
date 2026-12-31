package conformance

import (
	"sync/atomic"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// countingCodec counts the objects that the store decodes while a list of listStore runs.
type countingCodec struct {
	runtime.Codec

	// listing tells that a list of listStore runs.
	listing atomic.Bool

	// decodes counts the decodes of the lists.
	decodes atomic.Uint64
}

// Decode implements runtime.Decoder, and counts the decodes of a list.
func (c *countingCodec) Decode(
	data []byte,
	defaults *schema.GroupVersionKind,
	into runtime.Object,
) (runtime.Object, *schema.GroupVersionKind, error) {
	if c.listing.Load() {
		c.decodes.Add(1)
	}

	return c.Codec.Decode(data, defaults, into)
}
