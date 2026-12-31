package breaker

import (
	"context"
	"fmt"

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

// WaitForLoad returns a source of no events whose sync ends with the first load: the workers start after the load.
func WaitForLoad() source.TypedSyncingSource[reconcile.Request] {
	return loadSource{}
}

// firstLoad returns the channel that the first load closes, under the read lock.
func firstLoad() <-chan struct{} {
	mu.RLock()
	defer mu.RUnlock()

	return loaded
}
