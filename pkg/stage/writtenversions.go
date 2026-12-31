package stage

import (
	"context"
	"fmt"
	"sync"

	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/klog/v2"
)

// WrittenVersions maps the name of each object to the resourceVersion string of its last write, until its delete.
type WrittenVersions struct {
	sync.Map
}

// CacheBehind reports whether cached, the resourceVersion of the cached object name, is older than its last write.
func (w *WrittenVersions) CacheBehind(ctx context.Context, name, cached string) (bool, error) {
	stored, recorded := w.Load(name)
	if !recorded {
		return false, nil
	}

	written, _ := stored.(string)

	order, err := resourceversion.CompareResourceVersion(cached, written)
	if err != nil {
		return false, fmt.Errorf("failed to compare the cached resourceVersion %s with the last write %s: %w", cached,
			written, err)
	}

	if order < 0 {
		klog.FromContext(ctx).V(4).Info("Skipped the reconcile: the cache does not have the last write yet",
			"name", name,
			"cached", cached,
			"written", written)

		return true, nil
	}

	return false, nil
}
