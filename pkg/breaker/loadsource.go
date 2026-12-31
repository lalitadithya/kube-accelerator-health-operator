package breaker

import (
	"context"
	"fmt"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// loadSource is a source of no events whose sync ends with the first load, so its controller starts after the load.
type loadSource struct{}

// Start adds no event to the queue.
func (loadSource) Start(context.Context, workqueue.TypedRateLimitingInterface[reconcile.Request]) error {
	return nil
}

// WaitForSync returns when the first load ends, or with an error when ctx ends first.
func (loadSource) WaitForSync(ctx context.Context) error {
	select {
	case <-firstLoad():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("failed to wait for the load of the circuit breakers: %w", ctx.Err())
	}
}

// String names the source in the logs of the controller.
func (loadSource) String() string {
	return "the load of the circuit breakers"
}
