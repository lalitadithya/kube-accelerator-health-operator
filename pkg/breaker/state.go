package breaker

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/klog/v2"
)

// errNotLoaded is the error of Tripped, Admit, Release and Forget before a load ends.
var errNotLoaded = errors.New("the circuit breakers are not loaded")

var (
	// mu guards the state of the package: loaded and state.
	mu sync.RWMutex

	// loaded is closed when a load ends. Reset makes a new one.
	loaded = make(chan struct{})

	// state is the state that the last load read, which the admissions change, or nil before a load ends.
	state *breakers
)

// Tripped reports whether a breaker of policy is TRIPPED, under the read lock; true with an error before a load.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.CurrentState
func Tripped(policy string) (bool, error) {
	mu.RLock()
	defer mu.RUnlock()

	if state == nil {
		return true, errNotLoaded
	}

	policyBreakers := state.policies[policy]

	return policyBreakers != nil && policyBreakers.tripped(), nil
}

// Admit reserves node in the breakers of policy that guard it, under the write lock, or refuses with false at a trip.
func Admit(ctx context.Context, policy string, node *corev1.Node) (bool, error) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return false, errNotLoaded
	}

	policyBreakers := state.policies[policy]
	if policyBreakers == nil {
		return true, nil
	}

	if policyBreakers.tripped() {
		klog.FromContext(ctx).V(2).Info("Refused the quarantine: a circuit breaker of the policy is TRIPPED",
			"policy", policy,
			"node", node.Name)

		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	guards, err := policyBreakers.guards(ctx, node)
	if err != nil {
		return false, fmt.Errorf("failed to find the breakers of PipelinePolicy %s that guard the node: %w", policy, err)
	}

	if len(guards) == 0 {
		klog.FromContext(ctx).V(2).Info("Admitted the quarantine: no circuit breaker of the policy guards the node",
			"policy", policy,
			"node", node.Name)

		return true, nil
	}

	now := time.Now()
	if reserved(guards, node.Name, now) {
		return true, nil
	}

	tripped, err := policyBreakers.trip(ctx, guards, node.Name, now)
	if err != nil {
		return false, fmt.Errorf("failed to check the bounds of PipelinePolicy %s: %w", policy, err)
	}

	if tripped {
		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	policyBreakers.reserve(ctx, guards, node.Name, now)

	return true, nil
}

// Release removes the quarantined slot of nodeName from the breakers of policy, under the write lock.
func Release(ctx context.Context, policy, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	if policyBreakers := state.policies[policy]; policyBreakers != nil {
		policyBreakers.release(ctx, nodeName)
	}

	return nil
}

// Forget removes the quarantined slot of nodeName from the breakers of each policy, for a node whose Incident is gone.
func Forget(ctx context.Context, nodeName string) error {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return errNotLoaded
	}

	for _, policyBreakers := range state.policies {
		policyBreakers.release(ctx, nodeName)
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

// tripped reports whether a breaker of the policy is TRIPPED.
func (p *policyBreakers) tripped() bool {
	for _, breaker := range p.breakers {
		if breaker.state == StateTripped {
			return true
		}
	}

	return false
}

// guards returns the breakers of the policy whose pool has node.
func (p *policyBreakers) guards(ctx context.Context, node *corev1.Node) ([]*slidingWindowBreaker, error) {
	var guards []*slidingWindowBreaker

	for _, breaker := range p.breakers {
		selected, err := breaker.pool.selects(ctx, node)
		if err != nil {
			return nil, fmt.Errorf("failed to check breaker %s: %w", breaker.circuitBreaker.Name, err)
		}

		if selected {
			guards = append(guards, breaker)
		}
	}

	return guards, nil
}

// reserved reports whether each of guards counts nodeName already: in its quarantined slots and in its window.
func reserved(guards []*slidingWindowBreaker, nodeName string, now time.Time) bool {
	for _, breaker := range guards {
		if !breaker.quarantined.Has(nodeName) {
			return false
		}

		if !breaker.windowed() {
			continue
		}

		breaker.slideWindow(now)

		if _, counted := breaker.nodeToIndex[nodeName]; !counted {
			return false
		}
	}

	return true
}

// trip checks the bounds of each of guards for the admission of nodeName, and trips the first guard that it passes.
func (p *policyBreakers) trip(
	ctx context.Context,
	guards []*slidingWindowBreaker,
	nodeName string,
	now time.Time,
) (bool, error) {
	for _, breaker := range guards {
		totalNodes, err := breaker.pool.count()
		if err != nil {
			return false, fmt.Errorf("failed to count the nodes of breaker %s: %w", breaker.circuitBreaker.Name, err)
		}

		if totalNodes == 0 {
			continue
		}

		reached, err := breaker.boundReached(ctx, nodeName, totalNodes, now)
		if err != nil {
			return false, fmt.Errorf("failed to check breaker %s: %w", breaker.circuitBreaker.Name, err)
		}

		if !reached {
			continue
		}

		breaker.state = StateTripped
		breaker.recordState()

		klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED: the new quarantines of the policy wait for a reset",
			"policy", p.policy,
			"breaker", breaker.circuitBreaker.Name,
			"configMap", p.policy,
			"node", nodeName,
			"totalNodes", totalNodes)

		return true, nil
	}

	return false, nil
}

// storeTrip writes the states of the breakers when the ConfigMap does not keep a trip yet.
// NVSentinel: fault-quarantine/pkg/breaker/breaker.go: slidingWindowBreaker.ForceState
func (p *policyBreakers) storeTrip(ctx context.Context, configMaps typedcorev1.ConfigMapInterface) error {
	unwritten := false

	for _, breaker := range p.breakers {
		if breaker.state != breaker.storedState {
			unwritten = true
		}
	}

	if !unwritten {
		return nil
	}

	if err := p.store(ctx, configMaps); err != nil {
		return fmt.Errorf("failed to write the trip of PipelinePolicy %s: %w", p.policy, err)
	}

	klog.FromContext(ctx).Info("Wrote the state of the circuit breakers",
		"policy", p.policy,
		"configMap", p.policy,
		"state", StateTripped)

	return nil
}

// reserve adds nodeName to the window of each of guards at now and to its quarantined slots, and records the windows.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (p *policyBreakers) reserve(ctx context.Context, guards []*slidingWindowBreaker, nodeName string, now time.Time) {
	for _, breaker := range guards {
		breaker.addCordonEvent(nodeName, now)
		breaker.quarantined.Insert(nodeName)
		breaker.recordUtilization()
	}

	klog.FromContext(ctx).V(2).Info("Reserved the slots of the node in the circuit breakers",
		"policy", p.policy,
		"node", nodeName,
		"breakers", len(guards))
}

// release removes nodeName from the quarantined slots of each breaker of the policy; the windows keep its cordon.
func (p *policyBreakers) release(ctx context.Context, nodeName string) {
	released := false

	for _, breaker := range p.breakers {
		if breaker.quarantined.Has(nodeName) {
			breaker.quarantined.Delete(nodeName)

			released = true
		}
	}

	if !released {
		return
	}

	klog.FromContext(ctx).V(2).Info("Released the quarantined slots of the node in the circuit breakers",
		"policy", p.policy,
		"node", nodeName)
}
