package breaker

import (
	"context"
	"fmt"
	"sync"
	"time"

	"k8s.io/klog/v2"

	sharederrors "github.com/lalitadithya/kube-accelerator-health-operator/pkg/errors"
)

// errNotLoaded is the error of Stops, Admit, Unquarantine and Forget before a load ends.
var errNotLoaded = fmt.Errorf("the circuit breakers are not loaded: %w", sharederrors.ErrNotReady)

var (
	// mu guards the state of the package: loaded and state.
	mu sync.RWMutex

	// loaded is closed when a load ends. Reset makes a new one.
	loaded = make(chan struct{})

	// state is the state that the last load read, which the admissions change, or nil before a load ends.
	state *breakers
)

// Stops reports whether the breaker of rule is TRIPPED, and then logs that the reconcile of node stops.
// NVSentinel: fault-quarantine/pkg/reconciler/nodestore_loop.go: Reconciler.breakerStops
func Stops(ctx context.Context, rule, node string) (bool, error) {
	tripped, err := ruleTripped(rule)
	if err != nil {
		return true, fmt.Errorf("failed to read the state of the breaker of rule %s: %w", rule, err)
	}

	if tripped {
		klog.FromContext(ctx).V(2).Info("Skipped the reconcile: the circuit breaker of the rule is TRIPPED",
			"node", node,
			"rule", rule)
	}

	return tripped, nil
}

// ruleTripped reports whether the breaker of rule is TRIPPED, under the read lock; true with an error before a load.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.CurrentState
func ruleTripped(rule string) (bool, error) {
	mu.RLock()
	defer mu.RUnlock()

	if state == nil {
		return true, errNotLoaded
	}

	breaker := state.rules[rule]

	return breaker != nil && breaker.state == StateTripped, nil
}

// Admit reserves nodeName in the breaker of rule, under the write lock, or refuses with false at a trip of the breaker.
func Admit(ctx context.Context, rule, nodeName string) (bool, error) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return false, errNotLoaded
	}

	breaker := state.rules[rule]
	if breaker == nil {
		return true, nil
	}

	if breaker.state == StateTripped {
		klog.FromContext(ctx).V(2).Info("Refused the quarantine: the circuit breaker of the rule is TRIPPED",
			"rule", rule,
			"node", nodeName)

		return false, breaker.storeTrip(ctx, state.configMaps)
	}

	now := time.Now()
	if breaker.reserved(nodeName, now) {
		return true, nil
	}

	tripped, err := breaker.trip(ctx, nodeName, now)
	if err != nil {
		return false, fmt.Errorf("failed to check the bounds of rule %s: %w", rule, err)
	}

	if tripped {
		return false, breaker.storeTrip(ctx, state.configMaps)
	}

	breaker.reserve(ctx, nodeName, now)

	return true, nil
}

// Unquarantine removes the quarantined slot of nodeName from the breaker of rule, under the write lock.
func Unquarantine(ctx context.Context, rule, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	if breaker := state.rules[rule]; breaker != nil {
		breaker.removeSlot(ctx, nodeName)
	}

	return nil
}

// Forget removes the quarantined slot of nodeName from each breaker, for a node whose Incident is gone.
func Forget(ctx context.Context, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	for _, breaker := range state.rules {
		breaker.removeSlot(ctx, nodeName)
	}

	return nil
}

// Reset drops the state of the package, as a new process has it: the functions fail until the next load ends.
func Reset() {
	mu.Lock()
	defer mu.Unlock()

	state = nil
	loaded = make(chan struct{})
}

// install makes loadedState the state of the package, and ends the wait of the stages for the first load.
func install(loadedState *breakers) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		close(loaded)
	}

	state = loadedState
}
