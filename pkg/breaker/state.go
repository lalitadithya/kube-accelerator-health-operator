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

// Admit reserves node in the breaker of rule, as policy/rule, under the write lock, or refuses with false at a trip.
func Admit(ctx context.Context, rule string, node *corev1.Node) (bool, error) {
	mu.Lock()
	defer mu.Unlock()

	if state == nil {
		return false, errNotLoaded
	}

	ruleGuard, guarded := state.guards[rule]
	if !guarded {
		return true, nil
	}

	policyBreakers := ruleGuard.policyBreakers
	if policyBreakers.tripped() {
		klog.FromContext(ctx).V(2).Info("Refused the quarantine: a circuit breaker of the policy is TRIPPED",
			"rule", rule,
			"node", node.Name)

		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	breaker := ruleGuard.breaker
	if breaker == nil {
		klog.FromContext(ctx).V(2).Info("Admitted the quarantine: the rule has no circuit breaker",
			"rule", rule,
			"node", node.Name)

		return true, nil
	}

	now := time.Now()
	if breaker.reserved(node.Name, now) {
		return true, nil
	}

	tripped, err := policyBreakers.trip(ctx, breaker, node.Name, now)
	if err != nil {
		return false, fmt.Errorf("failed to check the bounds of rule %s: %w", rule, err)
	}

	if tripped {
		return false, policyBreakers.storeTrip(ctx, state.configMaps)
	}

	breaker.reserve(ctx, node.Name, now)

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

// breakerOf returns the breaker of the rule of the policy, or nil for a rule with no enabled circuit breaker.
func (p *policyBreakers) breakerOf(rule string) *slidingWindowBreaker {
	for _, breaker := range p.breakers {
		if breaker.rule == rule {
			return breaker
		}
	}

	return nil
}

// reserved reports whether the breaker counts nodeName already: in its quarantined slots and in its window.
func (b *slidingWindowBreaker) reserved(nodeName string, now time.Time) bool {
	if !b.quarantined.Has(nodeName) {
		return false
	}

	if !b.windowed() {
		return true
	}

	b.slideWindow(now)

	_, counted := b.nodeToIndex[nodeName]

	return counted
}

// trip checks the bounds of breaker for the admission of nodeName, and trips breaker when the node passes one.
func (p *policyBreakers) trip(
	ctx context.Context,
	breaker *slidingWindowBreaker,
	nodeName string,
	now time.Time,
) (bool, error) {
	totalNodes, err := breaker.pool.count()
	if err != nil {
		return false, fmt.Errorf("failed to count the nodes of breaker %s: %w", breaker.rule, err)
	}

	if totalNodes == 0 {
		return false, nil
	}

	reached, err := breaker.boundReached(ctx, nodeName, totalNodes, now)
	if err != nil {
		return false, fmt.Errorf("failed to check breaker %s: %w", breaker.rule, err)
	}

	if !reached {
		return false, nil
	}

	breaker.state = StateTripped
	breaker.recordState()

	klog.FromContext(ctx).Error(nil, "Circuit breaker TRIPPED: the new quarantines of the policy wait for a reset",
		"policy", p.policy,
		"breaker", breaker.rule,
		"configMap", p.policy,
		"node", nodeName,
		"totalNodes", totalNodes)

	return true, nil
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

// reserve adds nodeName to the window of the breaker at now and to its quarantined slots, and records the window.
// NVSentinel: fault-quarantine/pkg/reconciler/reconciler.go: Reconciler.recordCordonEventInCircuitBreaker
func (b *slidingWindowBreaker) reserve(ctx context.Context, nodeName string, now time.Time) {
	b.addCordonEvent(nodeName, now)
	b.quarantined.Insert(nodeName)
	b.recordUtilization()

	klog.FromContext(ctx).V(2).Info("Reserved the slots of the node in the circuit breaker",
		"policy", b.policy,
		"breaker", b.rule,
		"node", nodeName)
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
