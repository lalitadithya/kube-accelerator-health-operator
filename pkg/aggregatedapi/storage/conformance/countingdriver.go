package conformance

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/lalitadithya/kube-accelerator-health-operator/pkg/aggregatedapi/storage/mvcc"
	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// countingDriver is a driver that counts its ranges, and runs a hook after each range, before the store decodes it.
type countingDriver struct {
	mvcc.Driver

	// ranges counts the ranges of the driver.
	ranges atomic.Uint64

	// floor is the oldest revision that a range can read, after the compaction of RunTestList.
	floor atomic.Int64

	// mu guards hook.
	mu sync.Mutex

	// hook runs after each range, or is nil.
	hook rangeHook
}

// Range implements mvcc.Driver, with the count, the floor and the hook.
func (d *countingDriver) Range(ctx context.Context, request mvcc.RangeRequest) (*mvcc.RangeResponse, error) {
	d.ranges.Add(1)

	if floor := d.floor.Load(); request.Revision > 0 && request.Revision < floor {
		return nil, fmt.Errorf("%w: the test compacted the revisions before %d", sharederrors.ErrTooOld, floor)
	}

	response, err := d.Driver.Range(ctx, request)
	if err != nil {
		return nil, err
	}

	d.mu.Lock()
	hook := d.hook
	d.mu.Unlock()

	if hook != nil {
		if err := hook(ctx, response.Entries); err != nil {
			return nil, err
		}
	}

	return response, nil
}

// setHook sets the hook of the ranges, and returns a function that restores the hook before it.
func (d *countingDriver) setHook(hook rangeHook) func() {
	d.mu.Lock()
	previous := d.hook
	d.hook = hook
	d.mu.Unlock()

	return func() {
		d.mu.Lock()
		d.hook = previous
		d.mu.Unlock()
	}
}
