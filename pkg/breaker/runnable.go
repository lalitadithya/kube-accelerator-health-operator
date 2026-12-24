package breaker

import (
	"context"
	"fmt"

	"k8s.io/client-go/util/workqueue"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

// Loader is a runnable of the manager that runs Load with its configuration when the replica becomes the leader.
type Loader struct {
	// Config is the configuration of the load.
	Config Config
}

// Start runs the load. An error of the load stops the manager.
func (l *Loader) Start(ctx context.Context) error {
	if err := Load(ctx, l.Config); err != nil {
		return fmt.Errorf("failed to load the circuit breakers: %w", err)
	}

	return nil
}

// NeedLeaderElection returns true: the load runs only on the leader.
func (*Loader) NeedLeaderElection() bool {
	return true
}

// loadSource is a source of no events whose sync ends with the first load, so its controller starts after the load.
type loadSource struct{}

// WaitForLoad returns a source of no events whose sync ends with the first load: the workers start after the load.
func WaitForLoad() source.TypedSyncingSource[reconcile.Request] {
	return loadSource{}
}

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

// firstLoad returns the channel that the first load closes, under the read lock.
func firstLoad() <-chan struct{} {
	mu.RLock()
	defer mu.RUnlock()

	return loaded
}

// String names the source in the logs of the controller.
func (loadSource) String() string {
	return "the load of the circuit breakers"
}
